#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
from typing import Dict, Any

class Config:
    # 项目基本信息
    PROJECT_NAME = "电商推荐系统"
    VERSION = "1.0.0"
    
    # 数据存储配置
    DATABASE_CONFIG = {
        'host': os.getenv('DB_HOST', 'localhost'),
        'port': int(os.getenv('DB_PORT', 3306)),
        'user': os.getenv('DB_USER', 'root'),
        'password': os.getenv('DB_PASSWORD', 'password'),
        'database': os.getenv('DB_NAME', 'ecommerce_recommendation')
    }
    
    # Redis配置
    REDIS_CONFIG = {
        'host': os.getenv('REDIS_HOST', 'localhost'),
        'port': int(os.getenv('REDIS_PORT', 6379)),
        'db': int(os.getenv('REDIS_DB', 0)),
        'password': os.getenv('REDIS_PASSWORD', None)
    }
    
    # Kafka配置
    KAFKA_CONFIG = {
        'bootstrap_servers': os.getenv('KAFKA_SERVERS', 'localhost:9092'),
        'topics': {
            'user_behaviors': 'user-behaviors',
            'real_time_recommendations': 'real-time-recommendations',
            'feedback_events': 'feedback-events'
        }
    }
    
    # Spark配置
    SPARK_CONFIG = {
        'app_name': 'EcommerceRecommendation',
        'master': os.getenv('SPARK_MASTER', 'local[*]'),
        'executor_memory': '2g',
        'driver_memory': '1g'
    }
    
    # Flink配置
    FLINK_CONFIG = {
        'job_manager': os.getenv('FLINK_JOB_MANAGER', 'localhost:8081'),
        'parallelism': int(os.getenv('FLINK_PARALLELISM', 4))
    }
    
    # 推荐算法配置
    ALGORITHM_CONFIG = {
        'collaborative_filtering': {
            'k': 10,  # 邻居数量
            'similarity_metric': 'cosine',  # 相似度度量
            'min_support': 5  # 最小支持度
        },
        'content_based': {
            'feature_weights': {
                'category': 0.6,
                'brand': 0.3,
                'price': 0.1
            },
            'similarity_threshold': 0.7
        },
        'hybrid': {
            'weights': {
                'collaborative': 0.6,
                'content': 0.4
            }
        }
    }
    
    # A/B测试配置
    AB_TEST_CONFIG = {
        'default_experiment_duration': 7,  # 默认实验天数
        'significance_level': 0.05,  # 显著性水平
        'min_sample_size': 100  # 最小样本量
    }
    
    # API配置
    API_CONFIG = {
        'dashboard_port': 5000,
        'feedback_port': 8080,
        'rate_limit': '100/hour',
        'cors_origins': ['http://localhost:3000', 'http://127.0.0.1:3000']
    }
    
    # 日志配置
    LOGGING_CONFIG = {
        'level': 'INFO',
        'format': '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        'file': 'logs/recommendation_system.log'
    }
    
    @classmethod
    def get_database_url(cls) -> str:
        """获取数据库连接URL"""
        config = cls.DATABASE_CONFIG
        return f"mysql+pymysql://{config['user']}:{config['password']}@{config['host']}:{config['port']}/{config['database']}"
    
    @classmethod
    def get_redis_url(cls) -> str:
        """获取Redis连接URL"""
        config = cls.REDIS_CONFIG
        if config['password']:
            return f"redis://:{config['password']}@{config['host']}:{config['port']}/{config['db']}"
        else:
            return f"redis://{config['host']}:{config['port']}/{config['db']}"

class DevelopmentConfig(Config):
    """开发环境配置"""
    DEBUG = True
    TESTING = False
    
    # 开发环境特定配置
    DATABASE_CONFIG = {
        'host': 'localhost',
        'port': 3306,
        'user': 'dev_user',
        'password': 'dev_password',
        'database': 'ecommerce_recommendation_dev'
    }
    
    LOGGING_CONFIG = {
        'level': 'DEBUG',
        'format': '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        'file': 'logs/development.log'
    }

class ProductionConfig(Config):
    """生产环境配置"""
    DEBUG = False
    TESTING = False
    
    # 生产环境特定配置
    DATABASE_CONFIG = {
        'host': os.getenv('DB_HOST', 'db-server'),
        'port': int(os.getenv('DB_PORT', 3306)),
        'user': os.getenv('DB_USER', 'prod_user'),
        'password': os.getenv('DB_PASSWORD', 'secure_password'),
        'database': os.getenv('DB_NAME', 'ecommerce_recommendation_prod')
    }
    
    LOGGING_CONFIG = {
        'level': 'WARNING',
        'format': '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        'file': '/var/log/recommendation_system.log'
    }

class TestingConfig(Config):
    """测试环境配置"""
    DEBUG = True
    TESTING = True
    
    # 测试环境特定配置
    DATABASE_CONFIG = {
        'host': 'localhost',
        'port': 3306,
        'user': 'test_user',
        'password': 'test_password',
        'database': 'ecommerce_recommendation_test'
    }
    
    # 使用内存数据库进行测试
    SQLALCHEMY_DATABASE_URI = 'sqlite:///:memory:'

def get_config(env: str = None) -> Config:
    """根据环境获取配置"""
    if env is None:
        env = os.getenv('ENVIRONMENT', 'development')
    
    config_mapping = {
        'development': DevelopmentConfig,
        'production': ProductionConfig,
        'testing': TestingConfig
    }
    
    return config_mapping.get(env, DevelopmentConfig)