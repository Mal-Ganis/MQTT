@echo off
chcp 65001 >nul
echo ========================================
echo   关闭占用端口 3000 的进程
echo ========================================
echo.

echo 正在查找占用端口 3000 的进程...
netstat -ano | findstr :3000

echo.
echo 请输入要关闭的进程ID（PID），或按 Ctrl+C 取消
set /p pid="进程ID: "

if "%pid%"=="" (
    echo 未输入进程ID，退出
    pause
    exit /b
)

echo.
echo 正在关闭进程 %pid%...
taskkill /PID %pid% /F

if %errorlevel%==0 (
    echo.
    echo ✅ 进程已关闭！
    echo 现在可以重新启动服务器了
) else (
    echo.
    echo ❌ 关闭进程失败，可能原因：
    echo    1. 进程ID不正确
    echo    2. 没有管理员权限
    echo    3. 进程已不存在
)

echo.
pause

