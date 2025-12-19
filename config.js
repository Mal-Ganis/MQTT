// MQTT配置
const MQTT_CONFIG = {
    // 默认Broker地址（WebSocket协议）
    DEFAULT_BROKER: 'ws://localhost:8083/mqtt',
    
    // 备用Broker列表（如果主Broker不可用）
    BACKUP_BROKERS: [
        'ws://test.mosquitto.org:8080',  // 公共测试服务器
        'ws://broker.emqx.io:8083/mqtt'   // EMQ X公共服务器
    ],
    
    // 连接选项
    OPTIONS: {
        clean: true,           // 清除会话
        connectTimeout: 4000,  // 连接超时（毫秒）
        reconnectPeriod: 0,    // 设置为0禁用自动重连，避免无限重连导致卡死
        clientId: 'web_subscriber_' + Math.random().toString(16).substr(2, 8),
        username: '',          // 如果需要认证
        password: ''
    },
    
    // 默认主题
    DEFAULT_TOPICS: [
        'sensor/temperature',
        'sensor/humidity', 
        'sensor/pressure',
        'sensor/location'
    ],
    
    // 主题颜色映射（用于图表）
    TOPIC_COLORS: {
        'sensor/temperature': '#FF6384', // 红色
        'sensor/humidity': '#36A2EB',    // 蓝色
        'sensor/pressure': '#FFCE56',    // 黄色
        'sensor/location': '#4BC0C0'     // 青色
    },
    
    // 数据单位
    UNITS: {
        'sensor/temperature': '℃',
        'sensor/humidity': '% RH',
        'sensor/pressure': 'hPa',
        'sensor/location': '坐标'
    }
};

// 图表配置
const CHART_CONFIG = {
    MAX_DATA_POINTS: 50,      // 图表显示的最大数据点
    UPDATE_INTERVAL: 2000,     // 图表更新间隔（毫秒）
    ANIMATION_DURATION: 1000   // 动画持续时间
};

// 存储配置
const STORAGE_CONFIG = {
    LOCAL_STORAGE_KEY: 'mqtt_received_data',
    MAX_LOCAL_STORAGE_ITEMS: 1000,  // 本地存储最大条数
    AUTO_SAVE_INTERVAL: 30000       // 自动保存间隔（毫秒）
};

export { MQTT_CONFIG, CHART_CONFIG, STORAGE_CONFIG };