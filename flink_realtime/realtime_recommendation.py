#!/usr/bin/env python3
# -*- coding: utf-8 -*-

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors import FlinkKafkaConsumer, FlinkKafkaProducer
from pyflink.datastream.functions import ProcessFunction, KeyedProcessFunction
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.typeinfo import Types
from pyflink.datastream.window import TumblingProcessingTimeWindows
from pyflink.common import WatermarkStrategy, Duration
import json
import redis
import numpy as np
from datetime import datetime, timedelta
import argparse
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

class EnhancedBehaviorParser:
    
    @staticmethod
    def parse_behavior_data(behavior_json):
        try:
            data = json.loads(behavior_json)
            
            user_id = data.get('user_id')
            product_id = data.get('product_id')
            behavior_type = data.get('behavior_type')
            timestamp = data.get('timestamp')
            
            session_id = data.get('session_id', '')
            page_position = data.get('page_position', 0)
            referrer = data.get('referrer', '')
            duration = data.get('duration', 0)
            total_amount = data.get('total_amount', 0.0)
            
            return {
                'user_id': user_id,
                'product_id': product_id,
                'behavior_type': behavior_type,
                'timestamp': timestamp,
                'session_id': session_id,
                'page_position': page_position,
                'referrer': referrer,
                'duration': duration,
                'total_amount': total_amount,
                'parsed_time': datetime.now().isoformat()
            }
        except Exception as e:
            logging.error(f"解析行为数据失败: {e}")
            return None

class UserBehaviorProcessor(KeyedProcessFunction):
    
    def __init__(self, redis_host='localhost', redis_port=6379):
        self.redis_host = redis_host
        self.redis_port = redis_port
        self.redis_client = None
        
        self.realtime_window_minutes = 30
        self.cf_weight = 0.6
        self.realtime_weight = 0.4
        
    def open(self, parameters):
        self.redis_client = redis.Redis(
            host=self.redis_host, 
            port=self.redis_port, 
            decode_responses=True
        )
        
    def process_element(self, value, ctx):
        try:
            user_id = value['user_id']
            behavior_type = value['behavior_type']
            
            self._update_user_realtime_behavior(user_id, value)
            
            if behavior_type in ['view', 'click', 'add_to_cart']:
                recommendations = self._generate_recommendations(user_id)
                
                output_data = {
                    'user_id': user_id,
                    'timestamp': value['timestamp'],
                    'behavior_type': behavior_type,
                    'recommendations': recommendations,
                    'recommendation_strategy': 'weighted_fusion'
                }
                
                yield json.dumps(output_data)
                
        except Exception as e:
            logging.error(f"处理用户行为失败: {e}")
    
    def _update_user_realtime_behavior(self, user_id, behavior):
        try:
            behavior_key = f"user_realtime_behavior:{user_id}"
            
            current_time = datetime.now()
            window_start = current_time - timedelta(minutes=self.realtime_window_minutes)
            
            behavior_data = {
                'product_id': behavior['product_id'],
                'behavior_type': behavior['behavior_type'],
                'timestamp': behavior['timestamp'],
                'duration': behavior.get('duration', 0),
                'page_position': behavior.get('page_position', 0)
            }
            
            self.redis_client.zadd(
                behavior_key, 
                {json.dumps(behavior_data): current_time.timestamp()}
            )
            
            self.redis_client.zremrangebyscore(
                behavior_key, 0, window_start.timestamp()
            )
            
            self.redis_client.zremrangebyrank(behavior_key, 0, -101)
            
        except Exception as e:
            logging.error(f"更新用户实时行为失败: {e}")
    
    def _get_user_realtime_interests(self, user_id):
        try:
            behavior_key = f"user_realtime_behavior:{user_id}"
            
            recent_behaviors = self.redis_client.zrange(
                behavior_key, -50, -1
            )
            
            interests = {}
            
            for behavior_json in recent_behaviors:
                behavior = json.loads(behavior_json)
                product_id = behavior['product_id']
                behavior_type = behavior['behavior_type']
                
                weight = self._get_behavior_weight(behavior_type)
                
                if product_id not in interests:
                    interests[product_id] = 0
                
                interests[product_id] += weight
            
            return interests
            
        except Exception as e:
            logging.error(f"获取用户实时兴趣失败: {e}")
            return {}
    
    def _get_behavior_weight(self, behavior_type):
        weights = {
            'purchase': 5.0,
            'add_to_cart': 3.0,
            'favorite': 2.5,
            'click': 2.0,
            'view': 1.0,
            'share': 1.5
        }
        return weights.get(behavior_type, 1.0)
    
    def _get_collaborative_filtering_recommendations(self, user_id):
        try:
            cf_key = f"cf_recommendations:{user_id}"
            cf_recommendations = self.redis_client.get(cf_key)
            
            if cf_recommendations:
                return json.loads(cf_recommendations)
            else:
                return {}
                
        except Exception as e:
            logging.error(f"获取协同过滤推荐失败: {e}")
            return {}
    
    def _generate_recommendations(self, user_id):
        try:
            cf_recommendations = self._get_collaborative_filtering_recommendations(user_id)
            
            realtime_interests = self._get_user_realtime_interests(user_id)
            
            fused_recommendations = self._fuse_recommendations(
                cf_recommendations, 
                realtime_interests
            )
            
            top_recommendations = sorted(
                fused_recommendations.items(), 
                key=lambda x: x[1], 
                reverse=True
            )[:10]
            
            return dict(top_recommendations)
            
        except Exception as e:
            logging.error(f"生成推荐失败: {e}")
            return {}
    
    def _fuse_recommendations(self, cf_recommendations, realtime_interests):
        fused_scores = {}
        
        for product_id, cf_score in cf_recommendations.items():
            fused_scores[product_id] = cf_score * self.cf_weight
        
        for product_id, realtime_score in realtime_interests.items():
            if product_id in fused_scores:
                fused_scores[product_id] += realtime_score * self.realtime_weight
            else:
                fused_scores[product_id] = realtime_score * self.realtime_weight
        
        if fused_scores:
            max_score = max(fused_scores.values())
            if max_score > 0:
                fused_scores = {k: v/max_score for k, v in fused_scores.items()}
        
        return fused_scores

class RealTimeFeatureCalculator:
    
    def __init__(self):
        self.feature_window_minutes = 60
        
    def calculate_product_popularity(self, behavior_stream):
        return behavior_stream \
            .key_by(lambda x: x['product_id']) \
            .window(TumblingProcessingTimeWindows.of(Duration.minutes(5))) \
            .process(self._calculate_popularity)
    
    def _calculate_popularity(self, elements):
        product_id = elements[0]['product_id']
        
        view_count = sum(1 for e in elements if e['behavior_type'] == 'view')
        click_count = sum(1 for e in elements if e['behavior_type'] == 'click')
        cart_count = sum(1 for e in elements if e['behavior_type'] == 'add_to_cart')
        purchase_count = sum(1 for e in elements if e['behavior_type'] == 'purchase')
        
        popularity_score = (
            view_count * 0.1 + 
            click_count * 0.3 + 
            cart_count * 0.5 + 
            purchase_count * 1.0
        )
        
        return {
            'product_id': product_id,
            'timestamp': datetime.now().isoformat(),
            'view_count': view_count,
            'click_count': click_count,
            'cart_count': cart_count,
            'purchase_count': purchase_count,
            'popularity_score': popularity_score
        }
    
    def calculate_user_activity_level(self, behavior_stream):
        return behavior_stream \
            .key_by(lambda x: x['user_id']) \
            .window(TumblingProcessingTimeWindows.of(Duration.minutes(10))) \
            .process(self._calculate_activity_level)
    
    def _calculate_activity_level(self, elements):
        user_id = elements[0]['user_id']
        
        total_actions = len(elements)
        
        unique_products = len(set(e['product_id'] for e in elements))
        behavior_types = set(e['behavior_type'] for e in elements)
        
        activity_score = (
            total_actions * 0.4 + 
            unique_products * 0.4 + 
            len(behavior_types) * 0.2
        )
        
        return {
            'user_id': user_id,
            'timestamp': datetime.now().isoformat(),
            'total_actions': total_actions,
            'unique_products': unique_products,
            'behavior_diversity': len(behavior_types),
            'activity_score': activity_score
        }

class EnhancedRealTimeRecommendationSystem:
    
    def __init__(self, kafka_servers, input_topic, output_topic, redis_host='localhost'):
        self.kafka_servers = kafka_servers
        self.input_topic = input_topic
        self.output_topic = output_topic
        self.redis_host = redis_host
        
        self.env = StreamExecutionEnvironment.get_execution_environment()
        self.env.set_parallelism(1)
        
        self.env.add_jars(
            "file:///path/to/flink-sql-connector-kafka-1.16.0.jar"
        )
    
    def create_behavior_stream(self):
        kafka_props = {
            'bootstrap.servers': self.kafka_servers,
            'group.id': 'enhanced-recommendation-group'
        }
        
        return self.env.add_source(
            FlinkKafkaConsumer(
                topics=self.input_topic,
                deserialization_schema=SimpleStringSchema(),
                properties=kafka_props
            )
        )
    
    def create_recommendation_stream(self, behavior_stream):
        parsed_stream = behavior_stream \
            .map(EnhancedBehaviorParser.parse_behavior_data) \
            .filter(lambda x: x is not None) \
            .name("parse_behavior_data")
        
        recommendation_stream = parsed_stream \
            .key_by(lambda x: x['user_id']) \
            .process(UserBehaviorProcessor(self.redis_host)) \
            .name("generate_recommendations")
        
        return recommendation_stream
    
    def create_feature_streams(self, behavior_stream):
        feature_calculator = RealTimeFeatureCalculator()
        
        popularity_stream = feature_calculator.calculate_product_popularity(behavior_stream)
        
        activity_stream = feature_calculator.calculate_user_activity_level(behavior_stream)
        
        return popularity_stream, activity_stream
    
    def sink_to_kafka(self, data_stream, topic):
        kafka_props = {
            'bootstrap.servers': self.kafka_servers
        }
        
        data_stream.add_sink(
            FlinkKafkaProducer(
                topic=topic,
                serialization_schema=SimpleStringSchema(),
                producer_config=kafka_props
            )
        ).name(f"sink_to_{topic}")
    
    def run(self):
        logging.info("启动增强版实时推荐系统...")
        
        behavior_stream = self.create_behavior_stream()
        
        recommendation_stream = self.create_recommendation_stream(behavior_stream)
        
        popularity_stream, activity_stream = self.create_feature_streams(behavior_stream)
        
        self.sink_to_kafka(recommendation_stream, self.output_topic)
        
        self.sink_to_kafka(
            popularity_stream.map(json.dumps), 
            'product_popularity_topic'
        )
        self.sink_to_kafka(
            activity_stream.map(json.dumps), 
            'user_activity_topic'
        )
        
        self.env.execute("Enhanced Real-time Recommendation System")

def main():
    parser = argparse.ArgumentParser(description='增强版实时推荐系统')
    parser.add_argument('--kafka-servers', type=str, required=True, 
                       help='Kafka服务器地址')
    parser.add_argument('--input-topic', type=str, required=True, 
                       help='输入主题名称')
    parser.add_argument('--output-topic', type=str, required=True, 
                       help='输出主题名称')
    parser.add_argument('--redis-host', type=str, default='localhost',
                       help='Redis服务器地址')
    
    args = parser.parse_args()
    
    # 创建并运行推荐系统
    recommendation_system = EnhancedRealTimeRecommendationSystem(
        kafka_servers=args.kafka_servers,
        input_topic=args.input_topic,
        output_topic=args.output_topic,
        redis_host=args.redis_host
    )
    
    recommendation_system.run()

if __name__ == "__main__":
    main()