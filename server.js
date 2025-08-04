// WebSocketサーバー - server.js
const express = require('express');
const WebSocket = require('ws');
const http = require('http');
const path = require('path');

const app = express();
const server = http.createServer(app);

// 静的ファイルの提供（クライアントHTML用）
app.use(express.static(path.join(__dirname, 'public')));

// WebSocketサーバーの設定
const wss = new WebSocket.Server({ 
    server,
    perMessageDeflate: false // パフォーマンス向上のため
});

// 接続管理
const connections = new Map();
let connectionCounter = 0;

// WebSocket接続の処理
wss.on('connection', (ws, req) => {
    const connectionId = ++connectionCounter;
    const clientIP = req.socket.remoteAddress;
    const connectTime = new Date();
    
    console.log(`[${new Date().toISOString()}] 新しい接続: ID=${connectionId}, IP=${clientIP}`);
    
    // 接続情報を保存
    const connectionInfo = {
        id: connectionId,
        ws: ws,
        ip: clientIP,
        connectTime: connectTime,
        lastPing: null,
        lastPong: null,
        isAlive: true
    };
    
    connections.set(connectionId, connectionInfo);
    
    // メッセージ受信処理
    ws.on('message', (message) => {
        const messageStr = message.toString();
        const now = new Date();
        
        if (messageStr === 'ping') {
            // heartbeat受信
            connectionInfo.lastPing = now;
            connectionInfo.isAlive = true;
            
            // pongを返信
            ws.send('pong');
            connectionInfo.lastPong = now;
            
            console.log(`[${now.toISOString()}] Ping受信/Pong送信: ID=${connectionId}`);
        } else {
            console.log(`[${now.toISOString()}] メッセージ受信: ID=${connectionId}, Message=${messageStr}`);
        }
    });
    
    // 接続終了処理
    ws.on('close', (code, reason) => {
        console.log(`[${new Date().toISOString()}] 接続終了: ID=${connectionId}, Code=${code}, Reason=${reason}`);
        connections.delete(connectionId);
    });
    
    // エラー処理
    ws.on('error', (error) => {
        console.error(`[${new Date().toISOString()}] WebSocketエラー: ID=${connectionId}, Error=${error.message}`);
        connections.delete(connectionId);
    });
    
    // pong受信処理（WebSocketのbuilt-in heartbeat）
    ws.on('pong', () => {
        connectionInfo.isAlive = true;
        connectionInfo.lastPong = new Date();
    });
});

// 死活監視（30秒ごとに実行）
const heartbeatInterval = setInterval(() => {
    const now = new Date();
    console.log(`[${now.toISOString()}] 死活監視開始 - アクティブ接続数: ${connections.size}`);
    
    connections.forEach((connectionInfo, connectionId) => {
        const { ws, lastPing } = connectionInfo;
        
        // 60秒以上pingが来ていない場合は死んだと判定
        if (lastPing && (now - lastPing) > 60000) {
            console.log(`[${now.toISOString()}] 接続タイムアウト: ID=${connectionId}`);
            ws.terminate();
            connections.delete(connectionId);
            return;
        }
        
        // WebSocketのbuilt-in heartbeatもチェック
        if (!connectionInfo.isAlive) {
            console.log(`[${now.toISOString()}] 死活チェック失敗: ID=${connectionId}`);
            ws.terminate();
            connections.delete(connectionId);
            return;
        }
        
        connectionInfo.isAlive = false;
        ws.ping(); // built-in heartbeat送信
    });
}, 30000);

// サーバー統計情報のエンドポイント
app.get('/stats', (req, res) => {
    const stats = {
        totalConnections: connections.size,
        connections: Array.from(connections.values()).map(conn => ({
            id: conn.id,
            ip: conn.ip,
            connectTime: conn.connectTime,
            lastPing: conn.lastPing,
            lastPong: conn.lastPong,
            isAlive: conn.isAlive
        }))
    };
    res.json(stats);
});

// ヘルスチェックエンドポイント
app.get('/health', (req, res) => {
    res.json({
        status: 'ok',
        timestamp: new Date().toISOString(),
        connections: connections.size,
        uptime: process.uptime()
    });
});

// サーバー起動
const PORT = process.env.PORT || 8080;
server.listen(PORT, () => {
    console.log(`WebSocketサーバーが起動しました`);
    console.log(`HTTP: http://localhost:${PORT}`);
    console.log(`WebSocket: ws://localhost:${PORT}`);
});

// グレースフルシャットダウン
process.on('SIGTERM', () => {
    console.log('SIGTERM受信 - サーバーを終了します...');
    clearInterval(heartbeatInterval);
    
    // 全接続を閉じる
    connections.forEach((connectionInfo) => {
        connectionInfo.ws.close(1001, 'Server shutting down');
    });
    
    server.close(() => {
        console.log('サーバーが正常に終了しました');
        process.exit(0);
    });
});

process.on('SIGINT', () => {
    console.log('SIGINT受信 - サーバーを終了します...');
    clearInterval(heartbeatInterval);
    
    connections.forEach((connectionInfo) => {
        connectionInfo.ws.close(1001, 'Server shutting down');
    });
    
    server.close(() => {
        console.log('サーバーが正常に終了しました');
        process.exit(0);
    });
});

// 未処理の例外をキャッチ
process.on('uncaughtException', (error) => {
    console.error('未処理の例外:', error);
    process.exit(1);
});

process.on('unhandledRejection', (reason, promise) => {
    console.error('未処理のPromise拒否:', reason);
    process.exit(1);
});
