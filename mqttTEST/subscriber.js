// 全局变量
let mqttClient = null;
let receivedData = [];
let chart = null;
let isLogPaused = false;
let currentPage = 1;
const pageSize = 10;
let reconnectAttempts = 0;  // 重连尝试次数
const MAX_RECONNECT_ATTEMPTS = 3;  // 最大重连次数
let reconnectTimer = null;  // 重连定时器

// 防卡死机制
let messageQueue = [];  // 消息队列
let isProcessing = false;  // 是否正在处理
let lastUpdateTime = 0;  // 上次更新时间
const UPDATE_INTERVAL = 100;  // 界面更新间隔（毫秒），避免频繁更新导致卡死
let updateTimer = null;  // 更新定时器
const MAX_MESSAGES_PER_SECOND = 10;  // 每秒最大处理消息数
let messageCount = 0;  // 当前秒的消息计数
let messageCountResetTime = Date.now();  // 消息计数重置时间

// 系统初始化
function initializeSystem() {
    // 检查配置是否已加载
    if (!window.MQTT_CONFIG || !window.CHART_CONFIG || !window.STORAGE_CONFIG) {
        console.error('配置未加载，请检查 config.js 是否正确导入');
        setTimeout(initializeSystem, 100); // 延迟重试
        return;
    }
    
    updateTime();
    generateClientId();
    loadStoredData();
    setInterval(updateTime, 1000);
    setInterval(autoSaveData, STORAGE_CONFIG.AUTO_SAVE_INTERVAL);
    
    logSystem('系统初始化完成', 'success');
}

// 更新时间显示
function updateTime() {
    const now = new Date();
    document.getElementById('current-time').textContent = 
        now.toLocaleTimeString('zh-CN', { hour12: false });
    document.getElementById('last-update').textContent = 
        `最后更新: ${now.toLocaleTimeString('zh-CN', { hour12: false })}`;
}

// 生成客户端ID
function generateClientId() {
    const clientId = `web_sub_${Date.now()}_${Math.random().toString(36).substr(2, 9)}`;
    document.getElementById('client-id').value = clientId;
    MQTT_CONFIG.OPTIONS.clientId = clientId;
    return clientId;
}

// 连接到MQTT Broker
async function connectToBroker() {
    const brokerUrl = document.getElementById('broker-url').value.trim();
    if (!brokerUrl) {
        showAlert('请输入Broker地址', 'warning');
        return;
    }

    // 如果已有连接，先断开
    if (mqttClient) {
        try {
            mqttClient.end(true); // 强制断开
        } catch (e) {
            // 忽略断开错误
        }
        mqttClient = null;
    }

    // 重置重连计数
    reconnectAttempts = 0;
    stopAutoReconnect();

    updateConnectionStatus('connecting', '正在连接...');
    
    try {
        // 创建连接选项，禁用自动重连
        const options = {
            ...MQTT_CONFIG.OPTIONS,
            reconnectPeriod: 0  // 禁用自动重连
        };
        
        mqttClient = mqtt.connect(brokerUrl, options);
        
        setupClientListeners();
        
    } catch (error) {
        updateConnectionStatus('error', `连接失败: ${error.message}`);
        logSystem(`连接失败: ${error.message}`, 'error');
        enableConnectButton();
    }
}

// 设置MQTT客户端监听器
function setupClientListeners() {
    mqttClient.on('connect', () => {
        reconnectAttempts = 0;  // 连接成功，重置计数
        stopAutoReconnect();
        updateConnectionStatus('connected', '已连接');
        document.getElementById('subscribe-btn').disabled = false;
        document.getElementById('disconnect-btn').disabled = false;
        document.getElementById('connect-btn').disabled = true;
        logSystem(`成功连接到MQTT Broker`, 'success');
        
        // 自动订阅默认主题
        setTimeout(() => {
            subscribeTopics();
        }, 1000);
    });
    
    mqttClient.on('error', (error) => {
        updateConnectionStatus('error', `连接错误: ${error.message}`);
        logSystem(`连接错误: ${error.message}`, 'error');
        
        // 连接失败后，不自动重连，让用户手动重试
        enableConnectButton();
    });
    
    mqttClient.on('close', () => {
        updateConnectionStatus('disconnected', '连接已关闭');
        logSystem('MQTT连接已关闭', 'warning');
        enableConnectButton();
    });
    
    mqttClient.on('offline', () => {
        updateConnectionStatus('disconnected', '已断开连接');
        logSystem('MQTT连接已断开', 'warning');
        enableConnectButton();
    });
    
    mqttClient.on('end', () => {
        updateConnectionStatus('disconnected', '连接已结束');
        enableConnectButton();
    });
    
    mqttClient.on('message', (topic, message) => {
        // 使用队列和节流机制，避免卡死
        handleMessageWithThrottle(topic, message.toString());
    });
}

// 启用连接按钮
function enableConnectButton() {
    document.getElementById('subscribe-btn').disabled = true;
    document.getElementById('disconnect-btn').disabled = true;
    document.getElementById('connect-btn').disabled = false;
}

// 停止自动重连
function stopAutoReconnect() {
    if (reconnectTimer) {
        clearTimeout(reconnectTimer);
        reconnectTimer = null;
    }
}

// 带节流的消息处理
function handleMessageWithThrottle(topic, message) {
    // 检查消息频率限制
    const now = Date.now();
    if (now - messageCountResetTime >= 1000) {
        messageCount = 0;
        messageCountResetTime = now;
    }
    
    messageCount++;
    
    // 如果消息过多，丢弃部分消息并警告
    if (messageCount > MAX_MESSAGES_PER_SECOND) {
        if (messageCount === MAX_MESSAGES_PER_SECOND + 1) {
            logSystem(`⚠️ 消息频率过高，已限制处理速度（每秒最多${MAX_MESSAGES_PER_SECOND}条）`, 'warning');
        }
        return; // 丢弃超出的消息
    }
    
    // 添加到队列
    messageQueue.push({ topic, message, timestamp: now });
    
    // 如果不在处理中，启动处理
    if (!isProcessing) {
        processMessageQueue();
    }
}

// 处理消息队列
function processMessageQueue() {
    if (isProcessing || messageQueue.length === 0) {
        return;
    }
    
    isProcessing = true;
    
    // 批量处理消息（每次最多处理5条）
    const batchSize = 5;
    const batch = messageQueue.splice(0, batchSize);
    
    batch.forEach(({ topic, message }) => {
        try {
            processIncomingMessage(topic, message);
        } catch (error) {
            console.error('处理消息失败:', error);
        }
    });
    
    // 节流更新界面
    const now = Date.now();
    if (now - lastUpdateTime >= UPDATE_INTERVAL) {
        updateUI();
        lastUpdateTime = now;
    }
    
    isProcessing = false;
    
    // 如果还有消息，继续处理
    if (messageQueue.length > 0) {
        setTimeout(() => processMessageQueue(), 50);
    } else {
        // 队列为空，最后更新一次界面
        updateUI();
    }
}

// 统一更新界面（节流）
function updateUI() {
    try {
        updateStatistics();
        if (receivedData.length > 0) {
            updateChart();
        }
    } catch (error) {
        console.error('更新界面失败:', error);
    }
}

// 处理接收到的消息
function processIncomingMessage(topic, message) {
    const timestamp = new Date().toLocaleTimeString('zh-CN', { hour12: false });
    const fullTimestamp = new Date();
    
    try {
        // 数据验证：检查主题是否有效
        if (!topic || topic.trim() === '') {
            return; // 忽略无效主题
        }
        
        // 尝试解析JSON格式的消息
        let dataValue;
        const messageStr = message.toString().trim();
        
        if (!messageStr || messageStr === '') {
            return; // 忽略空消息
        }
        
        // 尝试解析JSON
        try {
            const parsedData = JSON.parse(messageStr);
            
            // 检查是否是预测数据格式（send.json格式）- 包含forecasts数组
            if (typeof parsedData === 'object' && parsedData !== null && 
                parsedData.forecasts && Array.isArray(parsedData.forecasts)) {
                // 这是预测数据格式，展开forecasts数组为多个数据项
                const batchId = parsedData.batch_id || '';
                const generatedAt = parsedData.generated_at || new Date().toISOString();
                const sensorId = parsedData.sensor_id || 1;
                const serialNumber = parsedData.serial_number || '';
                const sensorType = parsedData.sensor_type || 'Temperature';
                const modelInfo = parsedData.model_info || {};
                
                // 为每个预测项创建数据项
                parsedData.forecasts.forEach((forecast, index) => {
                    let forecastTimestamp;
                    try {
                        forecastTimestamp = new Date(forecast.timestamp);
                    } catch {
                        forecastTimestamp = new Date();
                    }
                    
                    const forecastItem = {
                        id: Date.now() + Math.random() + index,
                        timestamp: forecastTimestamp.toLocaleTimeString('zh-CN', { hour12: false }),
                        fullTimestamp: forecastTimestamp,
                        topic: topic,
                        value: {
                            value: forecast.value,
                            lower_bound: forecast.lower_bound,
                            upper_bound: forecast.upper_bound,
                            batch_id: batchId,
                            generated_at: generatedAt,
                            model_info: modelInfo
                        },
                        rawValue: forecast.value,
                        sensor_id: sensorId,
                        serial_number: serialNumber,
                        sensor_type: sensorType,
                        unit: MQTT_CONFIG.UNITS[topic] || '',
                        isForecast: true
                    };
                    
                    // 添加到数据数组
                    receivedData.unshift(forecastItem);
                    
                    // 检查数据限制
                    if (receivedData.length > STORAGE_CONFIG.MAX_LOCAL_STORAGE_ITEMS) {
                        receivedData.pop();
                    }
                    
                    // 更新界面
                    updateSensorCard(forecastItem);
                    updateDataTable(forecastItem);
                });
                
                logSystem(`收到预测数据批次 [${topic}]: ${parsedData.forecasts.length}条预测`, 'success');
                return; // 处理完成，直接返回
            }
            
            // 不是预测格式，继续原有处理逻辑
            dataValue = parsedData;
            
            // 如果解析出来是对象，尝试提取数值
            if (typeof dataValue === 'object' && dataValue !== null) {
                // 如果是数组，取第一个元素
                if (Array.isArray(dataValue) && dataValue.length > 0) {
                    dataValue = dataValue[0];
                }
                // 如果是对象，尝试提取第一个数值属性
                else if (!Array.isArray(dataValue)) {
                    const keys = Object.keys(dataValue);
                    // 如果只有一个属性且是数值，提取该值
                    if (keys.length === 1) {
                        const firstValue = dataValue[keys[0]];
                        if (typeof firstValue === 'number' || 
                            (typeof firstValue === 'string' && !isNaN(parseFloat(firstValue)))) {
                            dataValue = typeof firstValue === 'number' ? firstValue : parseFloat(firstValue);
                        }
                    }
                    // 如果有多个属性，尝试找到数值属性
                    else {
                        for (const key of keys) {
                            const val = dataValue[key];
                            if (typeof val === 'number' || 
                                (typeof val === 'string' && !isNaN(parseFloat(val)))) {
                                dataValue = typeof val === 'number' ? val : parseFloat(val);
                                break;
                            }
                        }
                    }
                }
            }
        } catch {
            // 如果不是JSON，尝试解析为数字
            const numValue = parseFloat(messageStr);
            if (!isNaN(numValue) && isFinite(numValue)) {
                dataValue = numValue;
                
                // 数据验证：检查数值是否合理
                if (topic.includes('temperature')) {
                    // 温度范围：-50 到 100 度
                    if (numValue < -50 || numValue > 100) {
                        logSystem(`⚠️ 异常温度数据已过滤: ${numValue}℃`, 'warning');
                        return;
                    }
                } else if (topic.includes('humidity')) {
                    // 湿度范围：0 到 100
                    if (numValue < 0 || numValue > 100) {
                        logSystem(`⚠️ 异常湿度数据已过滤: ${numValue}%`, 'warning');
                        return;
                    }
                }
            } else {
                dataValue = messageStr;
            }
        }
        
        // 构建数据项
        const dataItem = {
            id: Date.now() + Math.random(),
            timestamp: timestamp,
            fullTimestamp: fullTimestamp,
            topic: topic,
            value: dataValue,
            unit: MQTT_CONFIG.UNITS[topic] || ''
        };
        
        // 检查是否是标准传感器数据格式（temperature.json格式）
        if (typeof dataValue === 'object' && dataValue !== null && 
            dataValue.sensor_id !== undefined && 
            dataValue.sensor_type !== undefined && 
            dataValue.value !== undefined) {
            // 标准格式，保留完整对象
            dataItem.sensor_id = dataValue.sensor_id;
            dataItem.serial_number = dataValue.serial_number || '';
            dataItem.sensor_type = dataValue.sensor_type || '';
            dataItem.rawValue = dataValue.value;
            
            // 使用消息中的timestamp，如果存在
            if (dataValue.timestamp) {
                try {
                    dataItem.fullTimestamp = new Date(dataValue.timestamp);
                    dataItem.timestamp = dataItem.fullTimestamp.toLocaleTimeString('zh-CN', { hour12: false });
                } catch (e) {
                    // 如果时间戳解析失败，使用当前时间
                }
            }
        } else {
            // 非标准格式，rawValue就是value
            dataItem.rawValue = typeof dataValue === 'number' ? dataValue : 
                               (typeof dataValue === 'object' ? (dataValue.value || dataValue) : dataValue);
        }
        
        // 添加到数据数组
        receivedData.unshift(dataItem);
        
        // 检查数据限制（在添加后检查）
        if (receivedData.length > STORAGE_CONFIG.MAX_LOCAL_STORAGE_ITEMS) {
            receivedData.pop();
        }
        
        // 立即更新卡片和表格（这些更新很快）
        updateSensorCard(dataItem);
        updateDataTable(dataItem);
        
        // 日志记录（限制频率）
        if (Math.random() < 0.1) { // 只记录10%的消息，避免日志过多
            if (dataItem.isForecast) {
                logSystem(`收到预测 [${topic}]: ${dataItem.rawValue} (范围: ${dataItem.value.lower_bound}-${dataItem.value.upper_bound})`, 'info');
            } else if (dataItem.sensor_id !== undefined) {
                logSystem(`收到消息 [${topic}] 传感器${dataItem.sensor_id}: ${dataItem.rawValue}`, 'info');
            } else {
                const displayValue = typeof dataValue === 'object' ? JSON.stringify(dataValue) : dataValue;
                logSystem(`收到消息 [${topic}]: ${displayValue}`, 'info');
            }
        }
        
    } catch (error) {
        console.error('处理消息时出错:', error, 'Topic:', topic, 'Message:', message);
    }
}

// 订阅主题
function subscribeTopics() {
    if (!mqttClient || !mqttClient.connected) {
        showAlert('请先连接MQTT Broker', 'warning');
        return;
    }
    
    const topicInput = document.getElementById('topic-input').value.trim();
    if (!topicInput) {
        showAlert('请输入要订阅的主题', 'warning');
        return;
    }
    
    const topics = topicInput.split(',').map(t => t.trim()).filter(t => t);
    
    if (topics.length === 0) {
        showAlert('请输入有效的主题名称', 'warning');
        return;
    }
    
    topics.forEach(topic => {
        // 检查是否已经订阅
        const existingTopic = document.querySelector(`[data-topic="${topic}"]`);
        if (existingTopic) {
            logSystem(`主题 ${topic} 已订阅，跳过`, 'warning');
            return;
        }
        
        mqttClient.subscribe(topic, { qos: 0 }, (error) => {
            if (error) {
                logSystem(`订阅失败 [${topic}]: ${error.message}`, 'error');
                showAlert(`订阅失败: ${topic}`, 'error');
            } else {
                addTopicToList(topic);
                logSystem(`已订阅主题: ${topic}`, 'success');
            }
        });
    });
}

// 添加到主题列表
function addTopicToList(topic) {
    const topicList = document.getElementById('topic-list');
    const emptyTopic = topicList.querySelector('.empty-topic');
    
    if (emptyTopic) {
        emptyTopic.remove();
    }
    
    // 检查是否已存在
    if (topicList.querySelector(`[data-topic="${topic}"]`)) {
        return;
    }
    
    const topicElement = document.createElement('div');
    topicElement.className = 'topic-item';
    topicElement.dataset.topic = topic;
    topicElement.innerHTML = `
        <div class="topic-name">
            <i class="fas fa-rss"></i>
            <span>${topic}</span>
        </div>
        <button class="btn btn-sm btn-danger" onclick="unsubscribeTopic('${topic}')">
            <i class="fas fa-times"></i>
        </button>
    `;
    
    topicList.prepend(topicElement);
}

// 取消订阅主题
function unsubscribeTopic(topic) {
    if (mqttClient && mqttClient.connected) {
        mqttClient.unsubscribe(topic);
        logSystem(`已取消订阅: ${topic}`, 'warning');
    }
    
    const topicElement = document.querySelector(`[data-topic="${topic}"]`);
    if (topicElement) {
        topicElement.remove();
    }
    
    const topicList = document.getElementById('topic-list');
    if (topicList.children.length === 0) {
        topicList.innerHTML = '<div class="empty-topic">暂无订阅的主题</div>';
    }
}

// 添加主题到输入框
function addTopic(topic) {
    const input = document.getElementById('topic-input');
    const currentTopics = input.value.split(',').map(t => t.trim()).filter(t => t);
    
    if (!currentTopics.includes(topic)) {
        currentTopics.push(topic);
        input.value = currentTopics.join(', ');
    }
}

// 断开连接
function disconnectFromBroker() {
    stopAutoReconnect();  // 停止自动重连
    reconnectAttempts = 0;  // 重置重连计数
    
    // 清空消息队列
    messageQueue = [];
    isProcessing = false;
    messageCount = 0;
    
    if (mqttClient) {
        try {
            mqttClient.end(true);  // 强制断开，不触发重连
        } catch (e) {
            // 忽略错误
        }
        mqttClient = null;
    }
    
    updateConnectionStatus('disconnected', '已断开连接');
    document.getElementById('subscribe-btn').disabled = true;
    document.getElementById('disconnect-btn').disabled = true;
    document.getElementById('connect-btn').disabled = false;
    logSystem('已断开MQTT连接', 'warning');
}

// 测试连接
async function testConnection() {
    const brokerUrl = document.getElementById('broker-url').value.trim();
    if (!brokerUrl) {
        showAlert('请输入Broker地址', 'warning');
        return;
    }
    
    logSystem('正在测试连接...', 'info');
    
    try {
        const testClient = mqtt.connect(brokerUrl, {
            ...MQTT_CONFIG.OPTIONS,
            clientId: `test_${Date.now()}`
        });
        
        return new Promise((resolve) => {
            testClient.on('connect', () => {
                testClient.end();
                showAlert('连接测试成功！', 'success');
                logSystem('连接测试成功', 'success');
                resolve(true);
            });
            
            testClient.on('error', (error) => {
                testClient.end();
                showAlert(`连接测试失败: ${error.message}`, 'error');
                logSystem(`连接测试失败: ${error.message}`, 'error');
                resolve(false);
            });
            
            setTimeout(() => {
                testClient.end();
                showAlert('连接测试超时', 'warning');
                logSystem('连接测试超时', 'warning');
                resolve(false);
            }, 5000);
        });
        
    } catch (error) {
        showAlert(`连接测试异常: ${error.message}`, 'error');
        logSystem(`连接测试异常: ${error.message}`, 'error');
        return false;
    }
}

// 更新连接状态显示
function updateConnectionStatus(status, message) {
    const statusElement = document.getElementById('connection-status');
    const statusText = statusElement.querySelector('.status-text');
    
    statusElement.className = `status-indicator ${status}`;
    statusText.textContent = message;
    
    // 更新系统状态
    document.getElementById('system-status').textContent = 
        status === 'connected' ? '系统运行正常' : 
        status === 'connecting' ? '正在连接...' : 
        status === 'error' ? '连接异常' : '连接断开';
}

// 更新传感器卡片
function updateSensorCard(dataItem) {
    const sensorGrid = document.getElementById('sensor-grid');
    const placeholder = sensorGrid.querySelector('.sensor-card-placeholder');
    
    if (placeholder) {
        placeholder.remove();
    }
    
    let sensorCard = sensorGrid.querySelector(`[data-topic="${dataItem.topic}"]`);
    
    if (!sensorCard) {
        sensorCard = document.createElement('div');
        sensorCard.className = 'sensor-card';
        sensorCard.dataset.topic = dataItem.topic;
        
        const topicName = dataItem.topic.split('/').pop();
        const icon = getSensorIcon(dataItem.topic);
        const color = MQTT_CONFIG.TOPIC_COLORS[dataItem.topic] || '#3498db';
        
        sensorCard.style.background = `linear-gradient(135deg, ${color}99 0%, ${color} 100%)`;
        
        sensorCard.innerHTML = `
            <div class="sensor-icon">
                <i class="${icon}"></i>
            </div>
            <div class="sensor-value" id="value-${dataItem.topic.replace('/', '-')}">
                ${formatValue(dataItem.value)}
            </div>
            <div class="sensor-info">
                <div class="sensor-name">${getSensorName(topicName)}</div>
                <div class="sensor-unit">${dataItem.unit}</div>
                <div class="sensor-time">${dataItem.timestamp}</div>
            </div>
        `;
        
        sensorGrid.prepend(sensorCard);
    } else {
        const valueElement = sensorCard.querySelector(`.sensor-value`);
        const timeElement = sensorCard.querySelector(`.sensor-time`);
        
        if (valueElement) {
            valueElement.textContent = formatValue(dataItem.value);
        }
        if (timeElement) {
            timeElement.textContent = dataItem.timestamp;
        }
    }
}

// 获取传感器图标
function getSensorIcon(topic) {
    const icons = {
        'temperature': 'fas fa-thermometer-half',
        'humidity': 'fas fa-tint',
        'pressure': 'fas fa-tachometer-alt'
    };
    
    const key = topic.split('/').pop();
    return icons[key] || 'fas fa-sensor';
}

// 获取传感器名称
function getSensorName(topicKey) {
    const names = {
        'temperature': '温度',
        'humidity': '湿度', 
        'pressure': '气压'
    };
    
    return names[topicKey] || topicKey;
}

// 格式化数值
function formatValue(value) {
    // 如果是标准传感器数据格式对象，提取value字段
    if (typeof value === 'object' && value !== null && value.value !== undefined) {
        const numValue = typeof value.value === 'number' ? value.value : parseFloat(value.value);
        if (!isNaN(numValue) && isFinite(numValue)) {
            return numValue.toFixed(2);
        }
    }
    
    if (typeof value === 'number') {
        return value.toFixed(2);
    } else if (typeof value === 'object' && value !== null) {
        // 如果是对象，尝试提取数值
        if (Array.isArray(value) && value.length > 0) {
            const firstVal = value[0];
            if (typeof firstVal === 'number') {
                return firstVal.toFixed(2);
            }
        } else if (!Array.isArray(value)) {
            // 优先查找value字段
            if (value.value !== undefined) {
                const numValue = typeof value.value === 'number' ? value.value : parseFloat(value.value);
                if (!isNaN(numValue) && isFinite(numValue)) {
                    return numValue.toFixed(2);
                }
            }
            // 尝试找到第一个数值属性
            const keys = Object.keys(value);
            for (const key of keys) {
                const val = value[key];
                if (typeof val === 'number') {
                    return val.toFixed(2);
                } else if (typeof val === 'string') {
                    const num = parseFloat(val);
                    if (!isNaN(num) && isFinite(num)) {
                        return num.toFixed(2);
                    }
                }
            }
        }
        // 如果无法提取数值，显示简化的JSON
        const jsonStr = JSON.stringify(value);
        return jsonStr.length > 30 ? jsonStr.substring(0, 30) + '...' : jsonStr;
    } else if (typeof value === 'string') {
        // 尝试解析为数字
        const num = parseFloat(value);
        if (!isNaN(num) && isFinite(num)) {
            return num.toFixed(2);
        }
    }
    return value;
}

// 更新数据表格
function updateDataTable(dataItem) {
    const tableBody = document.getElementById('table-body');
    
    // 创建新行
    const row = document.createElement('tr');
    row.dataset.id = dataItem.id;
    row.dataset.topic = dataItem.topic;  // 添加 topic 属性用于过滤
    
    const topicName = dataItem.topic.split('/').pop();
    const icon = getSensorIcon(dataItem.topic);
    const color = MQTT_CONFIG.TOPIC_COLORS[dataItem.topic] || '#3498db';
    
    // 获取显示值（优先使用rawValue）
    const displayValue = dataItem.rawValue !== undefined ? dataItem.rawValue : dataItem.value;
    const formattedValue = formatValue(displayValue);
    
    // 如果是预测数据，显示范围
    let valueDisplay = `${formattedValue} ${dataItem.unit}`;
    if (dataItem.isForecast && dataItem.value && 
        dataItem.value.lower_bound !== undefined && 
        dataItem.value.upper_bound !== undefined) {
        valueDisplay = `${formattedValue} ${dataItem.unit} <span style="color: #7f8c8d; font-size: 0.9em;">(${dataItem.value.lower_bound.toFixed(1)}-${dataItem.value.upper_bound.toFixed(1)})</span>`;
    }
    
    // 构建表格行HTML
    let rowHTML = `
        <td>${dataItem.timestamp}</td>
        <td>
            <div class="topic-badge" style="background: ${color}20; color: ${color};">
                <i class="${icon}"></i>
                <span>${topicName}${dataItem.isForecast ? ' 📊' : ''}</span>
            </div>
        </td>
    `;
    
    // 如果有传感器ID，添加传感器信息列
    if (dataItem.sensor_id !== undefined) {
        rowHTML += `
            <td>传感器 #${dataItem.sensor_id}</td>
            <td>${dataItem.serial_number || '-'}</td>
        `;
    } else {
        rowHTML += `
            <td>-</td>
            <td>-</td>
        `;
    }
    
    rowHTML += `
        <td>${valueDisplay}</td>
        <td>
            <button class="btn btn-sm btn-outline" onclick="viewDetails('${dataItem.id}')">
                <i class="fas fa-eye"></i>
            </button>
            <button class="btn btn-sm btn-outline" onclick="deleteDataItem('${dataItem.id}')">
                <i class="fas fa-trash"></i>
            </button>
        </td>
    `;
    
    row.innerHTML = rowHTML;
    tableBody.prepend(row);
    
    // 更新表格过滤器选项
    updateTableFilter();
    
    // 更新分页
    updatePagination();
}

// 更新图表
function updateChart() {
    // 检查Chart.js是否已加载
    if (typeof Chart === 'undefined' || (Chart.version && Chart.version === 'failed')) {
        // 静默失败，不显示错误，避免影响其他功能
        if (!window.chartJsErrorShown) {
            window.chartJsErrorShown = true;
            console.warn('Chart.js 未加载，图表功能不可用');
        }
        return;
    }
    
    const ctx = document.getElementById('data-chart');
    if (!ctx) {
        console.warn('图表canvas元素不存在');
        return;
    }
    
    const chartType = document.getElementById('chart-type').value;
    const timeRange = document.getElementById('time-range').value;
    
    // 过滤数据
    let filteredData = receivedData;
    if (timeRange !== 'all') {
        const cutoffTime = new Date(Date.now() - parseInt(timeRange) * 60 * 1000);
        filteredData = receivedData.filter(item => 
            new Date(item.fullTimestamp) > cutoffTime
        );
    }
    
    if (filteredData.length === 0) {
        // 如果没有数据，清空图表
        if (chart) {
            chart.data.labels = [];
            chart.data.datasets = [];
            chart.update();
        }
        return;
    }
    
    // 按时间戳排序所有数据（从旧到新）
    const sortedData = [...filteredData].sort((a, b) => {
        const timeA = new Date(a.fullTimestamp).getTime();
        const timeB = new Date(b.fullTimestamp).getTime();
        return timeA - timeB;
    });
    
    // 获取所有唯一的时间戳作为labels（按时间顺序）
    const uniqueTimestamps = [...new Set(sortedData.map(item => item.timestamp))];
    const labels = uniqueTimestamps;
    
    // 创建一个时间戳到数据的映射（每个时间戳可能对应多个主题的数据）
    const timestampToData = new Map();
    sortedData.forEach(item => {
        const key = item.timestamp;
        if (!timestampToData.has(key)) {
            timestampToData.set(key, new Map());
        }
        timestampToData.get(key).set(item.topic, item);
    });
    
    // 按主题分组数据
    const topics = [...new Set(filteredData.map(item => item.topic))];
    
    const datasets = topics.map(topic => {
        // 为每个时间戳创建对应的数据点
        const values = uniqueTimestamps.map(timestamp => {
            const dataAtTime = timestampToData.get(timestamp);
            if (!dataAtTime || !dataAtTime.has(topic)) {
                return null; // 该时间点没有该主题的数据
            }
            
            const item = dataAtTime.get(topic);
            // 提取数值，优先使用rawValue
            let numValue = 0;
            const valueToUse = item.rawValue !== undefined ? item.rawValue : item.value;
            
            if (typeof valueToUse === 'number') {
                numValue = valueToUse;
            } else if (typeof valueToUse === 'string') {
                numValue = parseFloat(valueToUse);
                if (isNaN(numValue)) numValue = 0;
            } else if (typeof valueToUse === 'object' && valueToUse !== null) {
                // 如果是标准传感器数据格式，提取value字段
                if (valueToUse.value !== undefined) {
                    numValue = typeof valueToUse.value === 'number' ? 
                              valueToUse.value : parseFloat(valueToUse.value) || 0;
                } else if (Array.isArray(valueToUse) && valueToUse.length > 0) {
                    const firstVal = valueToUse[0];
                    numValue = typeof firstVal === 'number' ? firstVal : parseFloat(firstVal) || 0;
                } else if (!Array.isArray(valueToUse)) {
                    // 尝试找到第一个数值属性
                    const keys = Object.keys(valueToUse);
                    for (const key of keys) {
                        const val = valueToUse[key];
                        if (typeof val === 'number') {
                            numValue = val;
                            break;
                        } else if (typeof val === 'string') {
                            const parsed = parseFloat(val);
                            if (!isNaN(parsed) && isFinite(parsed)) {
                                numValue = parsed;
                                break;
                            }
                        }
                    }
                }
            }
            
            return numValue;
        });
        
        return {
            label: topic.split('/').pop(),
            data: values,
            borderColor: MQTT_CONFIG.TOPIC_COLORS[topic] || '#3498db',
            backgroundColor: MQTT_CONFIG.TOPIC_COLORS[topic] ? 
                MQTT_CONFIG.TOPIC_COLORS[topic] + '20' : 'rgba(52, 152, 219, 0.2)',
            borderWidth: 2,
            fill: chartType === 'line',
            tension: 0.4,
            spanGaps: false  // 不连接缺失的数据点（null值）
        };
    });
    
    // 确保有数据才创建/更新图表（检查是否有非null值）
    if (datasets.length === 0 || datasets.every(ds => {
        return ds.data.length === 0 || ds.data.every(v => v === null || v === undefined);
    })) {
        if (chart) {
            chart.data.labels = [];
            chart.data.datasets = [];
            chart.update();
        }
        return;
    }
    
    try {
        if (chart) {
            chart.data.labels = labels;
            chart.data.datasets = datasets;
            chart.update('none'); // 使用'none'模式避免动画导致卡顿
        } else {
            chart = new Chart(ctx, {
                type: chartType,
                data: {
                    labels: labels,
                    datasets: datasets
                },
                options: {
                    responsive: true,
                    maintainAspectRatio: false,
                    animation: {
                        duration: CHART_CONFIG.ANIMATION_DURATION
                    },
                    scales: {
                        y: {
                            beginAtZero: false,
                            grid: {
                                color: 'rgba(0, 0, 0, 0.1)'
                            }
                        },
                        x: {
                            grid: {
                                color: 'rgba(0, 0, 0, 0.1)'
                            }
                        }
                    },
                    plugins: {
                        legend: {
                            position: 'top',
                        },
                        tooltip: {
                            mode: 'index',
                            intersect: false
                        }
                    }
                }
            });
            console.log('图表初始化成功');
        }
    } catch (error) {
        console.error('图表更新失败:', error);
        if (!window.chartErrorShown) {
            window.chartErrorShown = true;
            logSystem('图表更新失败: ' + error.message, 'error');
        }
    }
}

// 更新图表类型
function updateChartType() {
    if (typeof Chart === 'undefined') {
        console.warn('Chart.js 未加载');
        return;
    }
    if (chart) {
        chart.config.type = document.getElementById('chart-type').value;
        chart.update();
    }
}

// 更新图表时间范围
function updateChartRange() {
    updateChart();
}

// 导出数据
function exportData(format) {
    if (receivedData.length === 0) {
        showAlert('没有数据可导出', 'warning');
        return;
    }
    
    let content, mimeType, filename;
    const timestamp = new Date().toISOString().slice(0, 19).replace(/[:]/g, '-');
    
    if (format === 'json') {
        content = JSON.stringify(receivedData, null, 2);
        mimeType = 'application/json';
        filename = `sensor_data_${timestamp}.json`;
    } else if (format === 'csv') {
        const headers = ['时间', '主题', '数值', '单位'];
        const rows = receivedData.map(item => [
            item.timestamp,
            item.topic,
            typeof item.value === 'object' ? JSON.stringify(item.value) : item.value,
            item.unit
        ]);
        
        content = [headers, ...rows].map(row => 
            row.map(cell => `"${cell}"`).join(',')
        ).join('\n');
        
        mimeType = 'text/csv';
        filename = `sensor_data_${timestamp}.csv`;
    }
    
    const blob = new Blob([content], { type: mimeType });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    URL.revokeObjectURL(url);
    
    logSystem(`数据已导出为${format.toUpperCase()}文件`, 'success');
    showAlert(`数据已导出为${filename}`, 'success');
}

// 清空本地数据
function clearLocalData() {
    if (confirm('确定要清空所有本地数据吗？此操作不可撤销。')) {
        receivedData = [];
        localStorage.removeItem(STORAGE_CONFIG.LOCAL_STORAGE_KEY);
        
        // 清空界面
        document.getElementById('sensor-grid').innerHTML = `
            <div class="sensor-card-placeholder">
                <i class="fas fa-thermometer-half fa-3x"></i>
                <p>等待数据...</p>
            </div>
        `;
        document.getElementById('table-body').innerHTML = '';
        document.getElementById('total-count').textContent = '0';
        document.getElementById('today-count').textContent = '0';
        
        if (chart) {
            chart.destroy();
            chart = null;
        }
        
        logSystem('已清空所有本地数据', 'warning');
        showAlert('已清空所有本地数据', 'warning');
    }
}

// 自动保存数据
function autoSaveData() {
    if (receivedData.length > 0) {
        try {
            const dataToSave = receivedData.slice(0, STORAGE_CONFIG.MAX_LOCAL_STORAGE_ITEMS);
            localStorage.setItem(
                STORAGE_CONFIG.LOCAL_STORAGE_KEY, 
                JSON.stringify(dataToSave)
            );
            document.getElementById('storage-status').textContent = '已保存';
            document.getElementById('storage-status').style.color = '#2ecc71';
        } catch (error) {
            document.getElementById('storage-status').textContent = '保存失败';
            document.getElementById('storage-status').style.color = '#e74c3c';
            logSystem(`自动保存失败: ${error.message}`, 'error');
        }
    }
}

// 加载存储的数据
function loadStoredData() {
    try {
        const storedData = localStorage.getItem(STORAGE_CONFIG.LOCAL_STORAGE_KEY);
        if (storedData) {
            receivedData = JSON.parse(storedData);
            
            // 更新统计信息
            updateStatistics();
            
            // 更新图表
            if (receivedData.length > 0) {
                updateChart();
                logSystem(`从本地存储加载了 ${receivedData.length} 条数据`, 'success');
            }
        }
    } catch (error) {
        logSystem(`加载存储数据失败: ${error.message}`, 'error');
    }
}

// 更新统计信息
function updateStatistics() {
    try {
        const totalCount = receivedData.length;
        const today = new Date().toDateString();
        const todayCount = receivedData.filter(item => {
            try {
                return new Date(item.fullTimestamp).toDateString() === today;
            } catch {
                return false;
            }
        }).length;
        
        const totalCountEl = document.getElementById('total-count');
        const todayCountEl = document.getElementById('today-count');
        const dataCountEl = document.getElementById('data-count');
        
        if (totalCountEl) totalCountEl.textContent = totalCount;
        if (todayCountEl) todayCountEl.textContent = todayCount;
        if (dataCountEl) dataCountEl.textContent = `数据: ${totalCount}条`;
    } catch (error) {
        console.error('更新统计信息失败:', error);
    }
}

// 更新表格过滤器
function updateTableFilter() {
    const filterSelect = document.getElementById('table-filter');
    const topics = [...new Set(receivedData.map(item => item.topic))];
    
    // 保存当前选择
    const currentValue = filterSelect.value;
    
    // 更新选项
    filterSelect.innerHTML = '<option value="all">全部主题</option>';
    topics.forEach(topic => {
        const option = document.createElement('option');
        option.value = topic;
        option.textContent = topic.split('/').pop();
        filterSelect.appendChild(option);
    });
    
    // 恢复之前的选择
    filterSelect.value = currentValue || 'all';
}

// 过滤表格
function filterTable() {
    const searchText = document.getElementById('table-search').value.toLowerCase();
    const filterTopic = document.getElementById('table-filter').value;
    
    const rows = document.querySelectorAll('#table-body tr');
    
    rows.forEach(row => {
        const topicBadge = row.querySelector('.topic-badge span');
        const topic = topicBadge ? topicBadge.textContent.toLowerCase() : '';
        const value = row.cells[2] ? row.cells[2].textContent.toLowerCase() : '';
        
        const matchesSearch = searchText === '' || 
            topic.includes(searchText) || 
            value.includes(searchText);
        
        const matchesTopic = filterTopic === 'all' || 
            row.dataset.topic === filterTopic;
        
        row.style.display = matchesSearch && matchesTopic ? '' : 'none';
    });
}

// 更新分页
function updatePagination() {
    const totalPages = Math.ceil(receivedData.length / pageSize);
    document.getElementById('page-info').textContent = `第${currentPage}页/共${totalPages}页`;
}

// 上一页
function prevPage() {
    if (currentPage > 1) {
        currentPage--;
        renderTablePage();
    }
}

// 下一页
function nextPage() {
    const totalPages = Math.ceil(receivedData.length / pageSize);
    if (currentPage < totalPages) {
        currentPage++;
        renderTablePage();
    }
}

// 渲染表格页
function renderTablePage() {
    const startIndex = (currentPage - 1) * pageSize;
    const endIndex = startIndex + pageSize;
    const pageData = receivedData.slice(startIndex, endIndex);
    
    const tableBody = document.getElementById('table-body');
    tableBody.innerHTML = '';
    
    pageData.forEach(dataItem => {
        updateDataTable(dataItem);
    });
    
    updatePagination();
}

// 查看数据详情
function viewDetails(id) {
    const dataItem = receivedData.find(item => item.id === id);
    if (dataItem) {
        let detailText = `
时间: ${dataItem.timestamp}
主题: ${dataItem.topic}
数值: ${formatValue(dataItem.rawValue !== undefined ? dataItem.rawValue : dataItem.value)} ${dataItem.unit}
        `;
        
        // 如果是预测数据，显示预测范围
        if (dataItem.isForecast && dataItem.value) {
            detailText += `
预测范围: ${dataItem.value.lower_bound.toFixed(1)} - ${dataItem.value.upper_bound.toFixed(1)} ${dataItem.unit}
批次ID: ${dataItem.value.batch_id || '-'}
生成时间: ${dataItem.value.generated_at || '-'}
            `;
            if (dataItem.value.model_info) {
                detailText += `
模型信息:
  模型名称: ${dataItem.value.model_info.model_name || '-'}
  预测范围: ${dataItem.value.model_info.forecast_horizon_hours || '-'}小时
  置信度: ${(dataItem.value.model_info.confidence_level * 100).toFixed(0)}%
                `;
            }
        }
        
        // 如果有传感器信息，添加显示
        if (dataItem.sensor_id !== undefined) {
            detailText += `
传感器ID: ${dataItem.sensor_id}
序列号: ${dataItem.serial_number || '-'}
传感器类型: ${dataItem.sensor_type || '-'}
            `;
        }
        
        detailText += `
完整数据: ${JSON.stringify(dataItem.value, null, 2)}
        `;
        
        showAlert(detailText, 'info', 15000);
        logSystem(`查看数据详情: ${id}`, 'info');
    }
}

// 删除数据项
function deleteDataItem(id) {
    if (confirm('确定要删除这条数据吗？')) {
        const index = receivedData.findIndex(item => item.id === id);
        if (index !== -1) {
            receivedData.splice(index, 1);
            
            // 从表格中移除
            const row = document.querySelector(`tr[data-id="${id}"]`);
            if (row) row.remove();
            
            // 更新统计
            updateStatistics();
            
            logSystem(`已删除数据: ${id}`, 'warning');
        }
    }
}

// 系统日志
function logSystem(message, type = 'info') {
    if (isLogPaused) return;
    
    const logContainer = document.getElementById('log-container');
    const timestamp = new Date().toLocaleTimeString('zh-CN', { hour12: false });
    
    const logEntry = document.createElement('div');
    logEntry.className = `log-entry ${type}`;
    logEntry.innerHTML = `
        <span class="log-time">[${timestamp}]</span>
        <span class="log-message">${message}</span>
    `;
    
    logContainer.appendChild(logEntry);
    logContainer.scrollTop = logContainer.scrollHeight;
}

// 清空日志
function clearLogs() {
    document.getElementById('log-container').innerHTML = '';
    logSystem('日志已清空', 'warning');
}

// 切换日志暂停
function toggleLogPause() {
    const pauseBtn = document.getElementById('pause-log-btn');
    isLogPaused = !isLogPaused;
    
    if (isLogPaused) {
        pauseBtn.innerHTML = '<i class="fas fa-play"></i> 继续';
        pauseBtn.classList.remove('btn-secondary');
        pauseBtn.classList.add('btn-warning');
        logSystem('日志记录已暂停', 'warning');
    } else {
        pauseBtn.innerHTML = '<i class="fas fa-pause"></i> 暂停';
        pauseBtn.classList.remove('btn-warning');
        pauseBtn.classList.add('btn-secondary');
        logSystem('日志记录已恢复', 'success');
    }
}

// 显示提示框
function showAlert(message, type = 'info', duration = 3000) {
    // 创建提示框
    const alertDiv = document.createElement('div');
    alertDiv.className = `alert alert-${type}`;
    alertDiv.innerHTML = `
        <div class="alert-content">
            <i class="fas fa-${getAlertIcon(type)}"></i>
            <span>${message}</span>
            <button class="alert-close" onclick="this.parentElement.parentElement.remove()">
                <i class="fas fa-times"></i>
            </button>
        </div>
    `;
    
    // 添加到页面
    document.body.appendChild(alertDiv);
    
    // 自动消失
    if (duration > 0) {
        setTimeout(() => {
            if (alertDiv.parentElement) {
                alertDiv.remove();
            }
        }, duration);
    }
    
    // 添加样式
    if (!document.querySelector('#alert-styles')) {
        const style = document.createElement('style');
        style.id = 'alert-styles';
        style.textContent = `
            .alert {
                position: fixed;
                top: 20px;
                right: 20px;
                z-index: 9999;
                min-width: 300px;
                max-width: 500px;
                animation: slideIn 0.3s ease;
            }
            
            @keyframes slideIn {
                from { transform: translateX(100%); opacity: 0; }
                to { transform: translateX(0); opacity: 1; }
            }
            
            .alert-content {
                background: white;
                border-radius: 8px;
                padding: 15px 20px;
                box-shadow: 0 5px 15px rgba(0,0,0,0.1);
                display: flex;
                align-items: center;
                gap: 12px;
                border-left: 4px solid;
            }
            
            .alert-info .alert-content { border-color: #3498db; }
            .alert-success .alert-content { border-color: #2ecc71; }
            .alert-warning .alert-content { border-color: #f39c12; }
            .alert-error .alert-content { border-color: #e74c3c; }
            
            .alert-close {
                background: none;
                border: none;
                cursor: pointer;
                margin-left: auto;
                color: #7f8c8d;
                padding: 5px;
            }
        `;
        document.head.appendChild(style);
    }
}

// 获取提示图标
function getAlertIcon(type) {
    const icons = {
        'info': 'info-circle',
        'success': 'check-circle',
        'warning': 'exclamation-triangle',
        'error': 'times-circle'
    };
    return icons[type] || 'info-circle';
}