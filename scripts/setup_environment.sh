#!/bin/bash

# 电商推荐系统环境设置脚本
# 用于安装项目依赖和配置环境

echo "开始设置电商推荐系统环境..."

# 检查Python版本
python_version=$(python3 -c 'import sys; print(".".join(map(str, sys.version_info[:2])))')
if [ "$python_version" != "3.8" ] && [ "$python_version" != "3.9" ] && [ "$python_version" != "3.10" ]; then
    echo "错误: 需要Python 3.8, 3.9 或 3.10，当前版本: $python_version"
    exit 1
fi

echo "Python版本检查通过: $python_version"

# 创建虚拟环境
if [ ! -d "venv" ]; then
    echo "创建Python虚拟环境..."
    python3 -m venv venv
fi

# 激活虚拟环境
source venv/bin/activate

# 安装Python依赖
echo "安装Python依赖包..."
pip install --upgrade pip

# 安装数据模拟模块依赖
pip install -r data_simulation/requirements.txt

# 安装公共依赖
pip install flask flask-cors flask-socketio pandas numpy scipy scikit-learn

# 创建必要的目录
echo "创建项目目录结构..."
mkdir -p data logs processed_data

# 设置环境变量
echo "设置环境变量..."
cat > .env << EOF
ENVIRONMENT=development
DB_HOST=localhost
DB_PORT=3306
DB_USER=root
DB_PASSWORD=password
DB_NAME=ecommerce_recommendation
REDIS_HOST=localhost
REDIS_PORT=6379
KAFKA_SERVERS=localhost:9092
SPARK_MASTER=local[*]
EOF

echo "环境设置完成！"
echo ""
echo "下一步操作:"
echo "1. 激活虚拟环境: source venv/bin/activate"
echo "2. 生成测试数据: python data_simulation/generate_data.py"
echo "3. 启动仪表盘: python dashboard/app.py"
echo "4. 启动反馈服务: python user_feedback/feedback_service.py"