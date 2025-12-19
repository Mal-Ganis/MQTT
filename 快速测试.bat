@echo off
chcp 65001 >nul
echo ========================================
echo   MQTT 接收端快速测试脚本
echo ========================================
echo.

echo [1/3] 检查 Node.js 环境...
where node >nul 2>&1
if %errorlevel% neq 0 (
    echo ❌ 未找到 Node.js，请先安装 Node.js
    pause
    exit /b 1
)
echo ✅ Node.js 已安装

echo.
echo [2/3] 安装依赖...
if not exist "Server\node_modules" (
    echo 正在安装服务器依赖...
    cd Server
    call npm install
    cd ..
)
if not exist "node_modules" (
    echo 正在安装测试脚本依赖...
    call npm install
)
echo ✅ 依赖安装完成

echo.
echo [3/3] 启动服务器...
echo.
echo ⚠️  服务器将在新窗口中启动
echo 📝 请保持此窗口打开，服务器运行中...
echo.
echo 🌐 浏览器将自动打开测试页面
echo.
start http://localhost:3000/Index.html
timeout /t 2 >nul

cd Server
start cmd /k "npm start"

echo.
echo ========================================
echo   测试说明
echo ========================================
echo.
echo 1. 等待服务器启动（约3-5秒）
echo 2. 在浏览器中：
echo    - 输入 Broker 地址: ws://test.mosquitto.org:8080
echo    - 点击"连接"按钮
echo    - 订阅主题: sensor/temperature
echo 3. 在新终端窗口运行测试脚本:
echo    node test-publisher.js
echo.
echo ========================================
echo.
pause

