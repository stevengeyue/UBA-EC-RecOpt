#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
电商推荐系统数据模拟生成器
生成用户、商品、行为等模拟数据
"""

import json
import random
from datetime import datetime, timedelta
from faker import Faker
import pandas as pd
import numpy as np
import click

class DataGenerator:
    def __init__(self):
        self.fake = Faker('zh_CN')
        self.user_ids = []
        self.product_ids = []
        
    def generate_users(self, num_users=1000):
        """生成用户数据，包含用户画像特征"""
        users = []
        for i in range(num_users):
            user_id = f"user_{i:06d}"
            self.user_ids.append(user_id)
            
            # 用户分层：VIP用户、普通用户、新用户
            user_tier = random.choices(['vip', 'regular', 'new'], weights=[0.1, 0.7, 0.2])[0]
            
            users.append({
                "user_id": user_id,
                "name": self.fake.name(),
                "age": random.randint(18, 65),
                "gender": random.choice(["男", "女"]),
                "location": self.fake.city(),
                "registration_date": self.fake.date_time_this_year().isoformat(),
                "preferred_categories": random.sample(["电子产品", "服装", "家居", "食品", "美妆"], 
                                                     random.randint(1, 3)),
                "user_tier": user_tier,
                "lifetime_value": round(random.uniform(0, 10000), 2) if user_tier == 'vip' else round(random.uniform(0, 1000), 2),
                "activity_score": random.randint(1, 100)
            })
        return users
    
    def generate_products(self, num_products=500):
        """生成商品数据，包含商品特征"""
        products = []
        categories = ["电子产品", "服装", "家居", "食品", "美妆"]
        
        for i in range(num_products):
            product_id = f"product_{i:06d}"
            self.product_ids.append(product_id)
            category = random.choice(categories)
            
            # 商品热度分层
            popularity = random.choices(['hot', 'normal', 'cold'], weights=[0.2, 0.6, 0.2])[0]
            
            products.append({
                "product_id": product_id,
                "name": f"{category}商品_{i}",
                "category": category,
                "price": round(random.uniform(10, 5000), 2),
                "brand": self.fake.company(),
                "description": self.fake.text(max_nb_chars=100),
                "stock": random.randint(0, 1000),
                "tags": random.sample(["热销", "新品", "打折", "推荐"], random.randint(1, 3)),
                "popularity": popularity,
                "quality_score": random.randint(1, 10),
                "click_through_rate": round(random.uniform(0.01, 0.5), 4)
            })
        return products
    
    def generate_behaviors(self, num_records=10000):
        """生成用户行为数据，包含详细的点击流信息"""
        behaviors = []
        behavior_types = ["view", "click", "add_to_cart", "purchase", "share", "favorite"]
        
        # 创建会话模式
        session_patterns = ['browsing', 'searching', 'purchasing', 'comparison']
        
        for i in range(num_records):
            user_id = random.choice(self.user_ids)
            product_id = random.choice(self.product_ids)
            behavior_type = random.choices(behavior_types, weights=[0.4, 0.3, 0.1, 0.1, 0.05, 0.05])[0]
            
            # 生成时间戳（最近30天内的随机时间）
            timestamp = self.fake.date_time_between(
                start_date="-30d", end_date="now"
            ).isoformat()
            
            # 会话ID生成（基于用户和时间模式）
            session_id = f"session_{hash(user_id + timestamp[:10]) % 10000:04d}"
            
            # 详细的行为属性
            behavior_attrs = {
                "user_id": user_id,
                "product_id": product_id,
                "behavior_type": behavior_type,
                "timestamp": timestamp,
                "session_id": session_id,
                "duration": random.randint(1, 300) if behavior_type in ["view", "click"] else 0,
                "page_position": random.randint(1, 20) if behavior_type in ["view", "click"] else None,
                "referrer": random.choice(["search", "recommendation", "category", "homepage", "external"]),
                "device": random.choice(["mobile", "desktop", "tablet"]),
                "location": self.fake.city(),
                "user_agent": self.fake.user_agent()
            }
            
            # 购买行为额外信息
            if behavior_type == "purchase":
                behavior_attrs.update({
                    "quantity": random.randint(1, 5),
                    "total_amount": round(random.uniform(10, 5000), 2),
                    "payment_method": random.choice(["alipay", "wechat", "credit_card", "debit_card"])
                })
            
            behaviors.append(behavior_attrs)
        return behaviors
    
    def generate_ratings(self, num_ratings=5000):
        """生成用户评分数据"""
        ratings = []
        for i in range(num_ratings):
            user_id = random.choice(self.user_ids)
            product_id = random.choice(self.product_ids)
            ratings.append({
                "user_id": user_id,
                "product_id": product_id,
                "rating": random.randint(1, 5),
                "timestamp": self.fake.date_time_this_year().isoformat(),
                "review": self.fake.text(max_nb_chars=50) if random.random() > 0.7 else "",
                "helpful_votes": random.randint(0, 50)
            })
        return ratings
    
    def generate_user_sessions(self, num_sessions=2000):
        """生成用户会话数据，用于会话分割分析"""
        sessions = []
        session_patterns = ['browsing', 'searching', 'purchasing', 'comparison']
        
        for i in range(num_sessions):
            user_id = random.choice(self.user_ids)
            session_id = f"session_{i:06d}"
            pattern = random.choice(session_patterns)
            
            # 会话开始和结束时间
            start_time = self.fake.date_time_between(start_date="-30d", end_date="now")
            duration = random.randint(60, 3600)  # 1分钟到1小时
            end_time = start_time + timedelta(seconds=duration)
            
            sessions.append({
                "session_id": session_id,
                "user_id": user_id,
                "start_time": start_time.isoformat(),
                "end_time": end_time.isoformat(),
                "duration": duration,
                "pattern": pattern,
                "page_views": random.randint(1, 50),
                "products_viewed": random.randint(1, 20),
                "conversion_rate": round(random.uniform(0, 0.1), 4)
            })
        return sessions
    
    def save_data(self, data, filename, output_dir="data"):
        """保存数据到JSON文件"""
        import os
        os.makedirs(output_dir, exist_ok=True)
        filepath = os.path.join(output_dir, filename)
        with open(filepath, 'w', encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        print(f"数据已保存到: {filepath}")

@click.command()
@click.option('--num_users', default=1000, help='用户数量')
@click.option('--num_products', default=500, help='商品数量')
@click.option('--num_behaviors', default=10000, help='行为记录数量')
@click.option('--num_ratings', default=5000, help='评分数量')
@click.option('--num_sessions', default=2000, help='会话数量')
@click.option('--output_dir', default='data', help='输出目录')
def main(num_users, num_products, num_behaviors, num_ratings, num_sessions, output_dir):
    """主函数：生成电商推荐系统测试数据"""
    generator = DataGenerator()
    
    print("开始生成用户数据...")
    users = generator.generate_users(num_users)
    generator.save_data(users, 'users.json', output_dir)
    
    print("开始生成商品数据...")
    products = generator.generate_products(num_products)
    generator.save_data(products, 'products.json', output_dir)
    
    print("开始生成行为数据...")
    behaviors = generator.generate_behaviors(num_behaviors)
    generator.save_data(behaviors, 'behaviors.json', output_dir)
    
    print("开始生成评分数据...")
    ratings = generator.generate_ratings(num_ratings)
    generator.save_data(ratings, 'ratings.json', output_dir)
    
    print("开始生成会话数据...")
    sessions = generator.generate_user_sessions(num_sessions)
    generator.save_data(sessions, 'sessions.json', output_dir)
    
    print("数据生成完成！")

if __name__ == "__main__":
    main()