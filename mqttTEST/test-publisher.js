/**
 * MQTT 测试发布脚本
 * 用于向接收端发送测试数据
 */

const mqtt = require('mqtt');

// MQTT Broker 配置
const BROKER_URL = 'mqtt://test.mosquitto.org:1883';  // MQTT 协议（非 WebSocket）
const WS_BROKER_URL = 'ws://test.mosquitto.org:8080';  // WebSocket 协议（用于浏览器）

// 如果使用 WebSocket，需要安装 ws 库
// npm install mqtt ws

console.log('🚀 MQTT 测试发布器启动...');
console.log(`📡 连接到: ${BROKER_URL}`);

// 连接到 MQTT Broker
const client = mqtt.connect(BROKER_URL, {
    clientId: `test_publisher_${Date.now()}`,
    clean: true,
    reconnectPeriod: 1000
});

// 连接成功
client.on('connect', () => {
    console.log('✅ 已连接到 MQTT Broker');
    console.log('📤 开始发送测试数据...\n');
    
    // 发送测试数据
    sendTestData();
});

// 连接错误
client.on('error', (error) => {
    console.error('❌ 连接错误:', error.message);
    console.log('\n💡 提示：如果连接失败，请检查：');
    console.log('   1. 网络连接是否正常');
    console.log('   2. Broker 地址是否正确');
    console.log('   3. 防火墙是否阻止连接');
    process.exit(1);
});

// 生成预测数据（send.json格式）
function generateForecastData(sensorType, sensorId, baseValue) {
    const now = new Date();
    const forecasts = [];
    const forecastCount = 5; // 每次生成5个预测点
    
    for (let i = 0; i < forecastCount; i++) {
        const forecastTime = new Date(now.getTime() + (i + 1) * 60 * 60 * 1000); // 每小时一个预测点
        const value = baseValue + (Math.random() - 0.5) * 2; // 基础值±1的随机变化
        const uncertainty = value * 0.1; // 10%的不确定性
        
        forecasts.push({
            timestamp: forecastTime.toISOString().slice(0, 19),
            value: parseFloat(value.toFixed(1)),
            lower_bound: parseFloat((value - uncertainty).toFixed(1)),
            upper_bound: parseFloat((value + uncertainty).toFixed(1))
        });
    }
    
    return {
        batch_id: `forecast_${now.toISOString().slice(0, 19).replace(/[:-]/g, '')}_SN${100000000 + sensorId}`,
        generated_at: now.toISOString(),
        sensor_id: sensorId,
        serial_number: `SN${100000000 + sensorId}`,
        sensor_type: sensorType,
        forecasts: forecasts,
        model_info: {
            model_name: "prophet",
            forecast_horizon_hours: 24,
            confidence_level: 0.95
        }
    };
}

// 发送测试数据
function sendTestData() {
    let messageCount = 0;
    const maxMessages = 10; // 发送10批预测数据
    
    const interval = setInterval(() => {
        if (messageCount >= maxMessages) {
            clearInterval(interval);
            console.log('\n✅ 测试数据发送完成！');
            console.log(`📊 共发送 ${maxMessages} 批预测数据`);
            client.end();
            process.exit(0);
        }
        
        messageCount++;
        
        // 发送温度预测数据（send.json格式）
        const temperatureBase = 20 + Math.random() * 15;
        const temperatureForecast = generateForecastData('Temperature', 1, temperatureBase);
        client.publish('sensor/temperature', JSON.stringify(temperatureForecast), { qos: 0 }, (err) => {
            if (!err) {
                console.log(`📤 [${messageCount}/${maxMessages}] sensor/temperature: ${temperatureForecast.forecasts.length}条预测 (值: ${temperatureForecast.forecasts[0].value}℃)`);
            }
        });
        
        // 每隔3批消息发送一次其他类型数据
        if (messageCount % 3 === 0) {
            // 发送湿度预测数据
            const humidityBase = 50 + Math.random() * 30;
            const humidityForecast = generateForecastData('Humidity', 2, humidityBase);
            client.publish('sensor/humidity', JSON.stringify(humidityForecast), { qos: 0 }, (err) => {
                if (!err) {
                    console.log(`📤 [${messageCount}] sensor/humidity: ${humidityForecast.forecasts.length}条预测 (值: ${humidityForecast.forecasts[0].value}% RH)`);
                }
            });
        }
        
        if (messageCount % 5 === 0) {
            // 发送气压预测数据
            const pressureBase = 980 + Math.random() * 40;
            const pressureForecast = generateForecastData('Pressure', 3, pressureBase);
            client.publish('sensor/pressure', JSON.stringify(pressureForecast), { qos: 0 }, (err) => {
                if (!err) {
                    console.log(`📤 [${messageCount}] sensor/pressure: ${pressureForecast.forecasts.length}条预测 (值: ${pressureForecast.forecasts[0].value} hPa)`);
                }
            });
        }
        
    }, 3000); // 每3秒发送一批
}

// 处理进程退出
process.on('SIGINT', () => {
    console.log('\n\n⚠️  用户中断，正在断开连接...');
    client.end();
    process.exit(0);
});


