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

// 发送测试数据
function sendTestData() {
    let messageCount = 0;
    const maxMessages = 20; // 发送20条测试消息
    
    const interval = setInterval(() => {
        if (messageCount >= maxMessages) {
            clearInterval(interval);
            console.log('\n✅ 测试数据发送完成！');
            console.log(`📊 共发送 ${maxMessages} 条消息`);
            client.end();
            process.exit(0);
        }
        
        messageCount++;
        
        // 发送温度数据
        const temperature = (20 + Math.random() * 15).toFixed(2);
        client.publish('sensor/temperature', temperature, { qos: 0 }, (err) => {
            if (!err) {
                console.log(`📤 [${messageCount}/${maxMessages}] sensor/temperature: ${temperature}℃`);
            }
        });
        
        // 每隔3条消息发送一次其他类型数据
        if (messageCount % 3 === 0) {
            // 发送湿度数据
            const humidity = (50 + Math.random() * 30).toFixed(2);
            client.publish('sensor/humidity', humidity, { qos: 0 }, (err) => {
                if (!err) {
                    console.log(`📤 [${messageCount}] sensor/humidity: ${humidity}% RH`);
                }
            });
        }
        
        if (messageCount % 5 === 0) {
            // 发送气压数据
            const pressure = (980 + Math.random() * 40).toFixed(2);
            client.publish('sensor/pressure', pressure, { qos: 0 }, (err) => {
                if (!err) {
                    console.log(`📤 [${messageCount}] sensor/pressure: ${pressure} hPa`);
                }
            });
        }
        
        if (messageCount % 7 === 0) {
            // 发送位置数据（JSON格式）
            const location = {
                lat: 39.9042 + (Math.random() - 0.5) * 0.1,
                lng: 116.4074 + (Math.random() - 0.5) * 0.1,
                sensorId: `sensor_${Math.floor(Math.random() * 3) + 1}`
            };
            client.publish('sensor/location', JSON.stringify(location), { qos: 0 }, (err) => {
                if (!err) {
                    console.log(`📤 [${messageCount}] sensor/location: ${JSON.stringify(location)}`);
                }
            });
        }
        
    }, 2000); // 每2秒发送一次
}

// 处理进程退出
process.on('SIGINT', () => {
    console.log('\n\n⚠️  用户中断，正在断开连接...');
    client.end();
    process.exit(0);
});


