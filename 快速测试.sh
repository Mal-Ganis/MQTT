#!/bin/bash

echo "========================================"
echo "  MQTT 接收端快速测试脚本"
echo "========================================"
echo ""

echo "[1/3] 检查 Node.js 环境..."
if ! command -v node &> /dev/null; then
    echo "❌ 未找到 Node.js，请先安装 Node.js"
    exit 1
fi
echo "✅ Node.js 已安装"

echo ""
echo "[2/3] 安装依赖..."
if [ ! -d "Server/node_modules" ]; then
    echo "正在安装服务器依赖..."
    cd Server
    npm install
    cd ..
fi
if [ ! -d "node_modules" ]; then
    echo "正在安装测试脚本依赖..."
    npm install
fi
echo "✅ 依赖安装完成"

echo ""
echo "[3/3] 启动服务器..."
echo ""
echo "⚠️  服务器将在后台启动"
echo "📝 按 Ctrl+C 停止服务器"
echo ""

# 启动服务器
cd Server
npm start &
SERVER_PID=$!
cd ..

# 等待服务器启动
sleep 3

# 尝试打开浏览器
if command -v xdg-open &> /dev/null; then
    xdg-open http://localhost:3000/Index.html
elif command -v open &> /dev/null; then
    open http://localhost:3000/Index.html
fi

echo ""
echo "========================================"
echo "  测试说明"
echo "========================================"
echo ""
echo "1. 等待服务器启动（约3-5秒）"
echo "2. 在浏览器中："
echo "   - 输入 Broker 地址: ws://test.mosquitto.org:8080"
echo "   - 点击'连接'按钮"
echo "   - 订阅主题: sensor/temperature"
echo "3. 在新终端窗口运行测试脚本:"
echo "   node test-publisher.js"
echo ""
echo "========================================"
echo ""
echo "按 Ctrl+C 停止服务器"

# 等待用户中断
wait $SERVER_PID

