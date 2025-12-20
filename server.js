const express = require('express');
const WebSocket = require('ws');
const cors = require('cors');
const fs = require('fs').promises;
const path = require('path');

const app = express();
const port = process.env.PORT || 3000;  // 支持环境变量指定端口

// 中间件
app.use(cors());
app.use(express.json());
app.use(express.static('../')); // 指向前端文件

// 数据存储路径
const DATA_DIR = path.join(__dirname, '../data');
const DATA_FILE = path.join(DATA_DIR, 'sensor_data.json');

// 确保数据目录存在
async function ensureDataDir() {
    try {
        await fs.access(DATA_DIR);
    } catch {
        await fs.mkdir(DATA_DIR, { recursive: true });
    }
}

// API路由
app.post('/api/data', async (req, res) => {
    try {
        await ensureDataDir();
        const data = req.body;
        data.timestamp = new Date().toISOString();
        
        // 读取现有数据
        let existingData = [];
        try {
            const fileContent = await fs.readFile(DATA_FILE, 'utf8');
            existingData = JSON.parse(fileContent);
        } catch (error) {
            // 文件不存在或为空，创建新数组
        }
        
        // 添加新数据
        existingData.push(data);
        
        // 保存到文件
        await fs.writeFile(DATA_FILE, JSON.stringify(existingData, null, 2));
        
        // 广播给所有WebSocket客户端
        broadcastData(data);
        
        res.json({ success: true, message: '数据保存成功', data });
    } catch (error) {
        res.status(500).json({ success: false, message: error.message });
    }
});

app.get('/api/data', async (req, res) => {
    try {
        await ensureDataDir();
        const fileContent = await fs.readFile(DATA_FILE, 'utf8');
        const data = JSON.parse(fileContent);
        res.json({ success: true, data });
    } catch (error) {
        res.json({ success: false, data: [] });
    }
});

// 创建HTTP服务器
function startServer(portToTry) {
    const server = app.listen(portToTry, () => {
        console.log(`✅ 后端服务器运行在 http://localhost:${portToTry}`);
        console.log(`🌐 前端访问地址: http://localhost:${portToTry}/Index.html`);
        console.log(`\n💡 测试提示：`);
        console.log(`   1. 打开浏览器访问上述地址`);
        console.log(`   2. 连接 MQTT Broker（如：ws://test.mosquitto.org:8080）`);
        console.log(`   3. 订阅主题后运行测试脚本：node ../test-publisher.js`);
    });
    
    server.on('error', (error) => {
        if (error.code === 'EADDRINUSE') {
            console.error(`\n❌ 端口 ${portToTry} 已被占用！`);
            console.log(`\n💡 解决方案：`);
            console.log(`   方案1：关闭占用端口的进程`);
            console.log(`   Windows: netstat -ano | findstr :${portToTry}`);
            console.log(`   然后: taskkill /PID <进程ID> /F`);
            console.log(`\n   方案2：使用其他端口`);
            console.log(`   设置环境变量: set PORT=3001`);
            console.log(`   或修改 server.js 中的端口号`);
            console.log(`\n   方案3：自动尝试下一个端口...`);
            
            // 自动尝试下一个端口
            const nextPort = portToTry + 1;
            if (nextPort <= portToTry + 10) {  // 最多尝试10个端口
                console.log(`\n🔄 正在尝试端口 ${nextPort}...`);
                setTimeout(() => startServer(nextPort), 1000);
            } else {
                console.error(`\n❌ 已尝试多个端口，请手动解决端口占用问题`);
                process.exit(1);
            }
        } else {
            console.error('服务器启动失败:', error);
            process.exit(1);
        }
    });
    
    return server;
}

const server = startServer(port);

// WebSocket服务器
const wss = new WebSocket.Server({ server });
const clients = new Set();

wss.on('connection', (ws) => {
    clients.add(ws);
    console.log('新的WebSocket客户端连接');
    
    ws.on('close', () => {
        clients.delete(ws);
        console.log('WebSocket客户端断开连接');
    });
});

// 广播数据给所有WebSocket客户端
function broadcastData(data) {
    const message = JSON.stringify({
        type: 'new_data',
        data: data
    });
    
    clients.forEach(client => {
        if (client.readyState === WebSocket.OPEN) {
            client.send(message);
        }
    });
}

console.log('✅ MQTT接收端系统已启动');
console.log('📁 数据保存路径:', DATA_DIR);