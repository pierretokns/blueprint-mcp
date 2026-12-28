/**
 * Extension WebSocket Server (Multi-Agent Local Hub + Peer Multiplexer)
 *
 * Allows multiple local MCP agents (T3 Code, Codex, Claude, subagents) to share
 * a single Chrome/Firefox Blueprint extension connection on localhost:5555 without
 * hitting "Port 5555 already in use":
 *   - The first process to bind `host:port` runs in HUB mode: it accepts the
 *     browser extension on `/` and sibling MCP agents on `/agent`.
 *   - Any subsequent process that sees EADDRINUSE automatically connects in PEER
 *     mode to `ws://host:port/agent` and transparently multiplexes JSON-RPC
 *     commands through the Hub with per-agent tab affinity and serialized dispatch.
 *   - If the Hub exits, connected Peers automatically race to promote to Hub or
 *     re-attach to the newly elected Hub.
 */

const http = require('http');
const { WebSocket, WebSocketServer } = require('ws');
const { getLogger } = require('./fileLogger');

function debugLog(...args) {
  if (global.DEBUG_MODE) {
    const logger = getLogger();
    logger.log('[ExtensionServer]', ...args);
  }
}

class ExtensionServer {
  constructor(port = 5555, host = '127.0.0.1') {
    this._port = port;
    this._host = host;
    this._role = 'idle'; // 'hub' | 'peer' | 'idle'
    this._stopped = false;

    // Hub state
    this._httpServer = null;
    this._wss = null;
    this._extensionWs = null;
    this._pendingRequests = new Map(); // requestId -> {resolve, reject}
    this._agentPeers = new Map(); // peerId -> { ws, clientId, lastTabId }
    this._commandQueue = Promise.resolve();
    this._activeExtensionTabId = null;
    this._hubLastTabId = null;

    // Peer state
    this._peerWs = null;
    this._peerPending = new Map(); // reqId -> {resolve, reject, timeoutId}
    this._peerExtensionConnected = false;
    this._reconnectTimer = null;

    // Shared state / callbacks
    this.onReconnect = null;
    this.onTabInfoUpdate = null;
    this._clientId = null;
    this._browserType = 'chrome';
    this._buildTimestamp = null;
    this._pingInterval = null;
  }

  getRole() {
    return this._role;
  }

  getBrowserType() {
    return this._browserType;
  }

  getBuildTimestamp() {
    return this._buildTimestamp;
  }

  /**
   * Start as Hub on host:port; on EADDRINUSE transparently join existing Hub as Peer.
   */
  async start() {
    this._stopped = false;
    try {
      await this._startHub();
      this._role = 'hub';
      return;
    } catch (error) {
      const isAddrInUse =
        error &&
        (error.code === 'EADDRINUSE' ||
          (error.message &&
            (error.message.includes('EADDRINUSE') ||
              error.message.includes('address already in use'))));

      if (!isAddrInUse) {
        throw error;
      }

      debugLog(`Port ${this._port} already in use; connecting as multi-agent peer...`);
      await this._connectAsPeer();
      this._role = 'peer';
    }
  }

  async _startHub() {
    return new Promise((resolve, reject) => {
      let settled = false;
      const fail = (err) => {
        if (!settled) {
          settled = true;
          this._cleanupHubSockets();
          reject(err);
        }
      };

      this._httpServer = http.createServer((req, res) => {
        if (req.url === '/health') {
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(
            JSON.stringify({
              role: 'hub',
              extensionConnected: this.isConnected(),
              browserType: this._browserType,
              peers: this._agentPeers.size,
            })
          );
          return;
        }
        res.writeHead(200);
        res.end('Extension WebSocket Server (Multi-Agent Hub)');
      });

      this._wss = new WebSocketServer({ server: this._httpServer });

      this._wss.on('error', (error) => {
        debugLog('WebSocketServer error:', error);
        fail(error);
      });

      this._wss.on('connection', (ws, req) => {
        const reqUrl = (req && req.url) || '/';
        if (reqUrl.startsWith('/agent')) {
          this._handleAgentPeerConnection(ws);
        } else {
          this._handleExtensionConnection(ws);
        }
      });

      this._httpServer.on('error', (error) => {
        debugLog('HTTP Server error:', error);
        fail(error);
      });

      this._httpServer.listen(this._port, this._host, () => {
        if (!settled) {
          settled = true;
          debugLog(`Hub listening on ${this._host}:${this._port}`);
          resolve();
        }
      });
    });
  }

  _cleanupHubSockets() {
    if (this._wss) {
      try {
        this._wss.close();
      } catch {}
      this._wss = null;
    }
    if (this._httpServer) {
      try {
        this._httpServer.close();
      } catch {}
      this._httpServer = null;
    }
  }

  _handleExtensionConnection(ws) {
    debugLog('Extension connection attempt');

    if (this._extensionWs && this._extensionWs.readyState === 1) {
      debugLog('Rejecting new connection - browser already connected');
      const errorMsg = {
        jsonrpc: '2.0',
        error: {
          code: -32001,
          message:
            'Another browser is already connected. Only one browser can be connected at a time.',
        },
      };
      ws.send(JSON.stringify(errorMsg));
      setTimeout(() => ws.close(1008, 'Already connected'), 100);
      return;
    }

    debugLog('Extension connected');

    const isReconnection = !!this._extensionWs;
    if (this._extensionWs) {
      this._extensionWs.close();
    }

    this._extensionWs = ws;
    this._activeExtensionTabId = null;

    if (this._pingInterval) {
      clearInterval(this._pingInterval);
      this._pingInterval = null;
    }

    this._pingInterval = setInterval(() => {
      if (ws.readyState === 1) {
        ws.ping();
        debugLog('Sent ping to extension');
      }
    }, 10000);

    this._broadcastPeerState();

    if (isReconnection && this.onReconnect) {
      this.onReconnect();
    }

    ws.on('message', (data) => {
      this._handleExtensionMessage(data);
    });

    ws.on('pong', () => {
      debugLog('Received pong from extension');
    });

    ws.on('close', () => {
      debugLog('Extension disconnected');
      if (this._extensionWs === ws) {
        this._extensionWs = null;
        this._activeExtensionTabId = null;
      }
      if (this._pingInterval) {
        clearInterval(this._pingInterval);
        this._pingInterval = null;
      }
      this._broadcastPeerState();
    });

    ws.on('error', (error) => {
      debugLog('WebSocket error:', error);
    });
  }

  _handleAgentPeerConnection(ws) {
    const peerId = `peer-${Math.random().toString(36).slice(2, 10)}`;
    const peerState = { ws, clientId: null, lastTabId: null };
    this._agentPeers.set(peerId, peerState);
    debugLog(`Agent peer connected: ${peerId} (total=${this._agentPeers.size})`);

    // Send immediate hub state handshake
    ws.send(
      JSON.stringify({
        type: 'hub_hello',
        peerId,
        extensionConnected: this.isConnected(),
        browserType: this._browserType,
        buildTimestamp: this._buildTimestamp,
      })
    );

    ws.on('message', async (raw) => {
      let msg;
      try {
        msg = JSON.parse(raw.toString());
      } catch {
        return;
      }

      if (msg.type === 'peer_client_id') {
        peerState.clientId = msg.clientId || null;
        return;
      }

      if (msg.type === 'agent_command') {
        const { reqId, method, params, timeout } = msg;
        try {
          const result = await this._dispatchSerialized(
            peerId,
            method,
            params || {},
            timeout || 30000
          );
          if (ws.readyState === 1) {
            ws.send(JSON.stringify({ type: 'agent_response', reqId, result }));
          }
        } catch (err) {
          if (ws.readyState === 1) {
            ws.send(
              JSON.stringify({
                type: 'agent_response',
                reqId,
                error: err && err.message ? err.message : String(err),
              })
            );
          }
        }
      }
    });

    ws.on('close', () => {
      this._agentPeers.delete(peerId);
      debugLog(`Agent peer disconnected: ${peerId} (total=${this._agentPeers.size})`);
    });

    ws.on('error', () => {
      this._agentPeers.delete(peerId);
    });
  }

  _broadcastPeerState() {
    const payload = JSON.stringify({
      type: 'extension_state',
      extensionConnected: this.isConnected(),
      browserType: this._browserType,
      buildTimestamp: this._buildTimestamp,
    });
    for (const peer of this._agentPeers.values()) {
      if (peer.ws.readyState === 1) {
        try {
          peer.ws.send(payload);
        } catch {}
      }
    }
  }

  async _connectAsPeer() {
    return new Promise((resolve, reject) => {
      const ws = new WebSocket(`ws://${this._host}:${this._port}/agent`);
      let settled = false;

      const connectTimeout = setTimeout(() => {
        if (!settled) {
          settled = true;
          try {
            ws.terminate();
          } catch {}
          reject(
            new Error(
              `Port ${this._port} is in use by a non-compatible process (peer handshake timeout).`
            )
          );
        }
      }, 4000);

      ws.on('message', (raw) => {
        let msg;
        try {
          msg = JSON.parse(raw.toString());
        } catch {
          return;
        }

        if (msg.type === 'hub_hello') {
          this._peerExtensionConnected = !!msg.extensionConnected;
          this._browserType = msg.browserType || 'chrome';
          this._buildTimestamp = msg.buildTimestamp || null;
          if (!settled) {
            settled = true;
            clearTimeout(connectTimeout);
            this._peerWs = ws;
            if (this._clientId) {
              ws.send(JSON.stringify({ type: 'peer_client_id', clientId: this._clientId }));
            }
            resolve();
          }
          return;
        }

        if (msg.type === 'extension_state') {
          const prev = this._peerExtensionConnected;
          this._peerExtensionConnected = !!msg.extensionConnected;
          this._browserType = msg.browserType || this._browserType;
          this._buildTimestamp = msg.buildTimestamp || this._buildTimestamp;
          if (this._peerExtensionConnected && !prev && this.onReconnect) {
            this.onReconnect();
          }
          return;
        }

        if (msg.type === 'agent_response') {
          const pending = this._peerPending.get(msg.reqId);
          if (!pending) return;
          this._peerPending.delete(msg.reqId);
          clearTimeout(pending.timeoutId);
          if (msg.error) {
            pending.reject(new Error(msg.error));
          } else {
            if (msg.result && 'currentTab' in msg.result && this.onTabInfoUpdate) {
              this.onTabInfoUpdate(msg.result.currentTab);
            }
            pending.resolve(msg.result);
          }
        }
      });

      ws.on('error', (err) => {
        if (!settled) {
          settled = true;
          clearTimeout(connectTimeout);
          reject(err);
        }
      });

      ws.on('close', () => {
        if (this._peerWs === ws) {
          this._peerWs = null;
          this._peerExtensionConnected = false;
        }
        // Fail any in-flight peer requests
        for (const [reqId, pending] of this._peerPending.entries()) {
          clearTimeout(pending.timeoutId);
          pending.reject(new Error('Hub connection closed'));
          this._peerPending.delete(reqId);
        }
        // Automatic hub failover if not explicitly stopped
        if (!this._stopped) {
          this._scheduleFailover();
        }
      });
    });
  }

  _scheduleFailover() {
    if (this._reconnectTimer || this._stopped) return;
    const delayMs = 150 + Math.floor(Math.random() * 200);
    this._reconnectTimer = setTimeout(async () => {
      this._reconnectTimer = null;
      if (this._stopped) return;
      try {
        await this.start();
        debugLog(`Failover complete; now running as ${this._role}`);
      } catch (err) {
        debugLog('Failover attempt failed, retrying:', err.message);
        this._scheduleFailover();
      }
    }, delayMs);
  }

  _handleExtensionMessage(data) {
    try {
      const message = JSON.parse(data.toString());
      debugLog('Received from extension:', message.method || 'response');

      if (message.id !== undefined && !message.method) {
        const pending = this._pendingRequests.get(message.id);
        if (pending) {
          this._pendingRequests.delete(message.id);
          const result = message.result || {};
          if (result && result.currentTab && result.currentTab.id !== undefined) {
            this._activeExtensionTabId = result.currentTab.id;
          } else if (result && 'currentTab' in result && result.currentTab === null) {
            this._activeExtensionTabId = null;
          }
          if (pending.ownerId === 'hub' && 'currentTab' in result && this.onTabInfoUpdate) {
            this.onTabInfoUpdate(result.currentTab);
          }

          if (message.error) {
            pending.reject(new Error(message.error.message || JSON.stringify(message.error)));
          } else {
            pending.resolve(message.result);
          }
        }
        return;
      }

      if (message.type === 'handshake') {
        this._browserType = message.browser || 'chrome';
        this._buildTimestamp = message.buildTimestamp || null;
        this._broadcastPeerState();
        return;
      }

      if (message.method && message.id === undefined) {
        if (
          message.method === 'notifications/tab_info_update' &&
          message.params &&
          message.params.currentTab &&
          this.onTabInfoUpdate
        ) {
          this.onTabInfoUpdate(message.params.currentTab);
        }
      }
    } catch (error) {
      debugLog('Error handling message:', error);
    }
  }

  _getOwnerLastTab(ownerId) {
    if (ownerId === 'hub') return this._hubLastTabId;
    const peer = this._agentPeers.get(ownerId);
    return peer ? peer.lastTabId : null;
  }

  _setOwnerLastTab(ownerId, tabId) {
    if (ownerId === 'hub') {
      this._hubLastTabId = tabId;
      return;
    }
    const peer = this._agentPeers.get(ownerId);
    if (peer) peer.lastTabId = tabId;
  }

  /**
   * Serialize commands across Hub + Peers and preserve per-agent tab affinity.
   */
  _dispatchSerialized(ownerId, method, params, timeout) {
    const run = async () => {
      const ownerTabId = this._getOwnerLastTab(ownerId);
      if (
        method === 'forwardCDPCommand' &&
        ownerTabId !== null &&
        this._activeExtensionTabId !== null &&
        this._activeExtensionTabId !== ownerTabId
      ) {
        try {
          await this._sendRawToExtension(ownerId, 'selectTab', { tabId: ownerTabId }, 5000);
        } catch (err) {
          debugLog(`Tab affinity restore failed for ${ownerId} tab=${ownerTabId}:`, err.message);
        }
      }

      const result = await this._sendRawToExtension(ownerId, method, params, timeout);
      if (result && result.currentTab && result.currentTab.id !== undefined) {
        this._setOwnerLastTab(ownerId, result.currentTab.id);
      } else if (method === 'createTab' && result && result.tabId !== undefined) {
        this._setOwnerLastTab(ownerId, result.tabId);
      } else if (method === 'closeTab') {
        this._setOwnerLastTab(ownerId, null);
      }
      return result;
    };

    const next = this._commandQueue.then(run, run);
    this._commandQueue = next.catch(() => {});
    return next;
  }

  async _sendRawToExtension(ownerId, method, params = {}, timeout = 30000) {
    if (!this._extensionWs || this._extensionWs.readyState !== 1) {
      throw new Error('Extension not connected. Please click the extension icon and click "Connect".');
    }

    const id = `${ownerId}_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 8)}`;

    return new Promise((resolve, reject) => {
      const timeoutId = setTimeout(() => {
        this._pendingRequests.delete(id);
        reject(new Error(`Request timeout: ${method}`));
      }, timeout);

      this._pendingRequests.set(id, {
        ownerId,
        resolve: (result) => {
          clearTimeout(timeoutId);
          resolve(result);
        },
        reject: (error) => {
          clearTimeout(timeoutId);
          reject(error);
        },
      });

      const message = {
        jsonrpc: '2.0',
        id,
        method,
        params,
      };

      debugLog('Sending to extension:', method, `(owner=${ownerId})`);
      this._extensionWs.send(JSON.stringify(message));
    });
  }

  /**
   * Public API: send a command (works identically in Hub or Peer mode).
   */
  async sendCommand(method, params = {}, timeout = 30000) {
    if (this._role === 'peer') {
      if (!this._peerWs || this._peerWs.readyState !== 1) {
        throw new Error('Local Blueprint Hub disconnected; reconnecting...');
      }
      const reqId = `r_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 8)}`;
      return new Promise((resolve, reject) => {
        const timeoutId = setTimeout(() => {
          this._peerPending.delete(reqId);
          reject(new Error(`Request timeout (peer): ${method}`));
        }, timeout + 2000);

        this._peerPending.set(reqId, { resolve, reject, timeoutId });
        this._peerWs.send(
          JSON.stringify({ type: 'agent_command', reqId, method, params, timeout })
        );
      });
    }

    return this._dispatchSerialized('hub', method, params, timeout);
  }

  setClientId(clientId) {
    this._clientId = clientId;
    debugLog('Client ID set to:', clientId);

    if (this._role === 'peer') {
      if (this._peerWs && this._peerWs.readyState === 1) {
        this._peerWs.send(JSON.stringify({ type: 'peer_client_id', clientId }));
      }
      return;
    }

    if (this.isConnected()) {
      this._extensionWs.send(
        JSON.stringify({
          jsonrpc: '2.0',
          method: 'authenticated',
          params: { client_id: clientId },
        })
      );
    }
  }

  isConnected() {
    if (this._role === 'peer') {
      return !!(this._peerWs && this._peerWs.readyState === 1 && this._peerExtensionConnected);
    }
    return !!(this._extensionWs && this._extensionWs.readyState === 1);
  }

  async stop({ notifyShutdown = false } = {}) {
    this._stopped = true;
    debugLog(`Stopping server (role=${this._role})`);

    if (this._reconnectTimer) {
      clearTimeout(this._reconnectTimer);
      this._reconnectTimer = null;
    }

    if (this._role === 'peer') {
      if (this._peerWs) {
        try {
          this._peerWs.close();
        } catch {}
        this._peerWs = null;
      }
      this._role = 'idle';
      return;
    }

    // Close peer connections first so they can fail over cleanly
    const hadPeers = this._agentPeers.size > 0;
    for (const peer of this._agentPeers.values()) {
      try {
        peer.ws.close(1001, 'Hub shutting down');
      } catch {}
    }
    this._agentPeers.clear();

    if (this._extensionWs) {
      // Only notifyShutdown if no peers existed; otherwise let extension grace period reconnect to promoted peer
      if (notifyShutdown && !hadPeers) {
        try {
          this._extensionWs.send(
            JSON.stringify({
              jsonrpc: '2.0',
              method: 'serverShuttingDown',
              params: {},
            })
          );
        } catch {}
      }
      this._extensionWs.close();
      this._extensionWs = null;
    }

    if (this._pingInterval) {
      clearInterval(this._pingInterval);
      this._pingInterval = null;
    }

    if (this._wss) {
      this._wss.close();
      this._wss = null;
    }

    this._role = 'idle';

    if (this._httpServer) {
      return new Promise((resolve) => {
        this._httpServer.close(() => {
          debugLog('Server stopped');
          resolve();
        });
      });
    }
  }
}

module.exports = { ExtensionServer };
