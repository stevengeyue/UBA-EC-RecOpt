# 电商推荐系统

这是一个基于用户行为分析的电商推荐系统，包含以下主要功能模块：

## 功能特性

- 用户行为数据收集与分析
- 实时推荐引擎
- A/B测试框架
- 数据可视化仪表板
- 用户反馈收集机制

## 技术架构

- Python后端服务
- Spark ETL数据处理管道
- Flink实时推荐计算
- SQLite数据库存储
- Flask Web界面展示

## 目录结构

```
├── ab_testing/              # A/B测试模块
├── common/                  # 公共配置文件
├── dashboard/               # 数据可视化仪表板
├── data/                    # 数据文件目录
├── data_simulation/         # 数据模拟生成器
├── flink_realtime/          # Flink实时推荐模块
├── spark_etl/               # Spark数据处理管道
└── user_feedback/           # 用户反馈服务
```

## 环境要求

- Python 3.8+
- Git

## 安装依赖

```bash
pip install -r data_simulation/requirements.txt
```

主要依赖包括：
- faker==18.11.2 (用于生成模拟数据)
- pandas==2.0.3 (数据分析)
- numpy==1.24.3 (数值计算)
- click==8.1.7 (命令行工具)

## 快速开始

1. 运行数据生成器：`python enhanced_data_generator.py`
2. 启动推荐系统：`python enhanced_main.py`
3. 查看仪表板：访问 http://localhost:5000

## 部署说明

系统支持本地开发和生产环境部署，详细配置请参考各模块文档。