    #!/usr/bin/env python3
# -*- coding: utf-8 -*-

import json
import sqlite3
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Tuple
import logging
from dataclasses import dataclass, asdict
from scipy import stats
import random
import threading
import time

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

@dataclass
class ExperimentVariant:
    variant_id: str
    name: str
    description: str
    traffic_allocation: float  # 流量分配比例
    algorithm_config: Dict  # 算法配置
    is_control: bool = False

@dataclass
class ExperimentMetrics:
    variant_id: str
    date: str
    sample_size: int
    impressions: int
    clicks: int
    conversions: int
    gmv: float
    ctr: float
    conversion_rate: float
    avg_order_value: float
    statistical_significance: Optional[float] = None
    confidence_level: Optional[float] = None
    p_value: Optional[float] = None
    is_winner: bool = False

@dataclass
class ExperimentConfig:
    experiment_id: str
    name: str
    description: str
    start_date: str
    end_date: str
    variants: List[ExperimentVariant]
    metrics_to_track: List[str]
    min_sample_size: int = 1000
    significance_level: float = 0.05
    power: float = 0.8
    is_active: bool = True

class EnhancedABTestingFramework:
    
    def __init__(self, db_path: str = "dashboard/data/dashboard.db"):
        self.db_path = db_path
        self.conn = None
        self.active_experiments = {}
        self.experiment_results = {}
        self.user_assignments = {}  # 用户分配到实验变体
        self.metrics_history = {}
        self.load_data()
        
    def load_data(self):
        try:
            self.conn = sqlite3.connect(self.db_path)
            
            self.behaviors_df = pd.read_sql_query("SELECT * FROM behaviors", self.conn)
            self.behaviors_df['timestamp'] = pd.to_datetime(self.behaviors_df['timestamp'])
            self.behaviors_df = pd.read_sql_query("SELECT * FROM behaviors", self.conn)
            self.behaviors_df['timestamp'] = pd.to_datetime(self.behaviors_df['timestamp'])
            logger.info(f"加载了 {len(self.behaviors_df)} 条行为数据")
            
            self.recommendations_df = pd.read_sql_query("SELECT * FROM recommendations", self.conn)
            self.recommendations_df['timestamp'] = pd.to_datetime(self.recommendations_df['timestamp'])
            logger.info(f"加载了 {len(self.recommendations_df)} 条推荐数据")
            
            try:
                self.ab_test_df = pd.read_sql_query("SELECT * FROM ab_test_results", self.conn)
                self.ab_test_df['date'] = pd.to_datetime(self.ab_test_df['date'])
                logger.info(f"加载了 {len(self.ab_test_df)} 条A/B测试数据")
            except:
                self.ab_test_df = pd.DataFrame()
                logger.info("没有A/B测试历史数据")
            
            self.initialize_experiments()
            
        except Exception as e:
            logger.error(f"数据加载失败: {e}")
            self.generate_demo_experiments()
    
    def initialize_experiments(self):
        recommendation_experiment = ExperimentConfig(
            experiment_id="rec_algo_test_2024",
            name="推荐算法效果对比测试",
            description="对比不同推荐算法在点击率、转化率和GMV方面的表现",
            start_date=datetime.now().strftime("%Y-%m-%d"),
            end_date=(datetime.now() + timedelta(days=30)).strftime("%Y-%m-%d"),
            variants=[
                ExperimentVariant(
                    variant_id="control",
                    name="控制组 - 协同过滤",
                    description="使用传统的协同过滤算法",
                    traffic_allocation=0.25,
                    algorithm_config={"algorithm": "collaborative_filtering", "weight": 1.0},
                    is_control=True
                ),
                ExperimentVariant(
                    variant_id="treatment_a",
                    name="实验组A - 混合推荐",
                    description="协同过滤 + 内容推荐混合",
                    traffic_allocation=0.25,
                    algorithm_config={"algorithm": "hybrid", "weight": 1.0}
                ),
                ExperimentVariant(
                    variant_id="treatment_b",
                    name="实验组B - 实时推荐",
                    description="基于实时行为的推荐算法",
                    traffic_allocation=0.25,
                    algorithm_config={"algorithm": "real_time", "weight": 1.0}
                ),
                ExperimentVariant(
                    variant_id="treatment_c",
                    name="实验组C - 深度学习",
                    description="基于深度学习的推荐算法",
                    traffic_allocation=0.25,
                    algorithm_config={"algorithm": "deep_learning", "weight": 1.0}
                )
            ],
            metrics_to_track=["ctr", "conversion_rate", "gmv", "avg_order_value"],
            min_sample_size=1000,
            significance_level=0.05,
            power=0.8
        )
        recommendation_experiment = ExperimentConfig(
            experiment_id="rec_algo_test_2024",
            name="推荐算法效果对比测试",
            description="对比不同推荐算法在点击率、转化率和GMV方面的表现",
            start_date=datetime.now().strftime("%Y-%m-%d"),
            end_date=(datetime.now() + timedelta(days=30)).strftime("%Y-%m-%d"),
            variants=[
                ExperimentVariant(
                    variant_id="control",
                    name="控制组 - 协同过滤",
                    description="使用传统的协同过滤算法",
                    traffic_allocation=0.25,
                    algorithm_config={"algorithm": "collaborative_filtering", "weight": 1.0},
                    is_control=True
                ),
                ExperimentVariant(
                    variant_id="treatment_a",
                    name="实验组A - 混合推荐",
                    description="协同过滤 + 内容推荐混合",
                    traffic_allocation=0.25,
                    algorithm_config={"algorithm": "hybrid", "weight": 1.0}
                ),
                ExperimentVariant(
                    variant_id="treatment_b",
                    name="实验组B - 实时推荐",
                    description="基于实时行为的推荐算法",
                    traffic_allocation=0.25,
                    algorithm_config={"algorithm": "real_time", "weight": 1.0}
                ),
                ExperimentVariant(
                    variant_id="treatment_c",
                    name="实验组C - 深度学习",
                    description="基于深度学习的推荐算法",
                    traffic_allocation=0.25,
                    algorithm_config={"algorithm": "deep_learning", "weight": 1.0}
                )
            ],
            metrics_to_track=["ctr", "conversion_rate", "gmv", "avg_order_value"],
            min_sample_size=1000,
            significance_level=0.05,
            power=0.8
        )
        
        ui_experiment = ExperimentConfig(
            experiment_id="ui_layout_test_2024",
            name="推荐界面布局测试",
            description="测试不同的推荐商品展示布局对用户体验的影响",
            start_date=datetime.now().strftime("%Y-%m-%d"),
            end_date=(datetime.now() + timedelta(days=21)).strftime("%Y-%m-%d"),
            variants=[
                ExperimentVariant(
                    variant_id="control",
                    name="控制组 - 传统网格布局",
                    description="2x2网格布局",
                    traffic_allocation=0.33,
                    algorithm_config={"layout": "grid", "items_per_row": 2},
                    is_control=True
                ),
                ExperimentVariant(
                    variant_id="treatment_a",
                    name="实验组A - 卡片式布局",
                    description="大尺寸卡片布局",
                    traffic_allocation=0.33,
                    algorithm_config={"layout": "card", "items_per_row": 1}
                ),
                ExperimentVariant(
                    variant_id="treatment_b",
                    name="实验组B - 列表布局",
                    description="垂直列表布局",
                    traffic_allocation=0.34,
                    algorithm_config={"layout": "list", "items_per_row": 1}
                )
            ],
            metrics_to_track=["ctr", "engagement_time", "bounce_rate"],
            min_sample_size=500,
            significance_level=0.05,
            power=0.8
        )
        
        self.active_experiments = {
            "rec_algo_test_2024": recommendation_experiment,
            "ui_layout_test_2024": ui_experiment
        }
        
        logger.info(f"初始化了 {len(self.active_experiments)} 个实验")
    
    def assign_user_to_variant(self, user_id: str, experiment_id: str) -> str:
        """将用户分配到实验变体"""
        if experiment_id not in self.active_experiments:
            logger.warning(f"实验 {experiment_id} 不存在")
            return "control"
        
        experiment = self.active_experiments[experiment_id]
        
        # 使用用户ID的哈希值确保分配的一致性
        import hashlib
        hash_value = int(hashlib.md5(f"{user_id}_{experiment_id}".encode()).hexdigest(), 16)
        
        # 根据流量分配比例选择变体
        allocation_point = hash_value % 100 / 100.0
        cumulative_allocation = 0.0
        
        for variant in experiment.variants:
            cumulative_allocation += variant.traffic_allocation
            if allocation_point <= cumulative_allocation:
                return variant.variant_id
        
        # 默认返回最后一个变体
        return experiment.variants[-1].variant_id
    
    def get_user_variant(self, user_id: str, experiment_id: str) -> str:
        """获取用户的实验变体"""
        assignment_key = f"{user_id}_{experiment_id}"
        
        if assignment_key not in self.user_assignments:
            self.user_assignments[assignment_key] = self.assign_user_to_variant(user_id, experiment_id)
        
        return self.user_assignments[assignment_key]
    
    def track_event(self, user_id: str, experiment_id: str, event_type: str, 
                   product_id: Optional[str] = None, value: Optional[float] = None):
        """跟踪实验事件"""
        variant = self.get_user_variant(user_id, experiment_id)
        
        event_data = {
            'user_id': user_id,
            'experiment_id': experiment_id,
            'variant_id': variant,
            'event_type': event_type,
            'product_id': product_id,
            'value': value,
            'timestamp': datetime.now().isoformat()
        }
        
        # 保存事件到数据库
        try:
            event_df = pd.DataFrame([event_data])
            event_df.to_sql('experiment_events', self.conn, if_exists='append', index=False)
            logger.debug(f"跟踪事件: {event_type} for user {user_id} in variant {variant}")
        except Exception as e:
            logger.error(f"保存事件失败: {e}")
    
    def calculate_metrics(self, experiment_id: str, date: str) -> List[ExperimentMetrics]:
        """计算实验指标"""
        if experiment_id not in self.active_experiments:
            logger.warning(f"实验 {experiment_id} 不存在")
            return []
        
        experiment = self.active_experiments[experiment_id]
        metrics_list = []
        
        for variant in experiment.variants:
            variant_id = variant.variant_id
            
            # 获取该变体的用户数据
            variant_users = [uid for uid, assign_key in self.user_assignments.items() 
                           if assign_key == variant_id and experiment_id in uid]
            
            # 如果没有用户数据，使用模拟数据
            if not variant_users:
                metrics = self.generate_demo_metrics(variant_id, date)
                metrics_list.append(metrics)
                continue
            
            # 提取用户ID
            user_ids = [uid.split('_')[0] for uid in variant_users]
            
            # 计算基础指标
            impressions = len(self.behaviors_df[
                (self.behaviors_df['user_id'].isin(user_ids)) & 
                (self.behaviors_df['timestamp'].dt.date == pd.to_datetime(date).date())
            ])
            
            clicks = len(self.behaviors_df[
                (self.behaviors_df['user_id'].isin(user_ids)) & 
                (self.behaviors_df['behavior_type'] == 'click') &
                (self.behaviors_df['timestamp'].dt.date == pd.to_datetime(date).date())
            ])
            
            conversions = len(self.behaviors_df[
                (self.behaviors_df['user_id'].isin(user_ids)) & 
                (self.behaviors_df['behavior_type'] == 'purchase') &
                (self.behaviors_df['timestamp'].dt.date == pd.to_datetime(date).date())
            ])
            
            # 计算GMV（模拟数据）
            gmv = conversions * random.uniform(50, 200)
            
            # 计算转化率
            ctr = clicks / max(impressions, 1)
            conversion_rate = conversions / max(clicks, 1)
            avg_order_value = gmv / max(conversions, 1)
            
            metrics = ExperimentMetrics(
                variant_id=variant_id,
                date=date,
                sample_size=len(user_ids),
                impressions=impressions,
                clicks=clicks,
                conversions=conversions,
                gmv=gmv,
                ctr=round(ctr, 4),
                conversion_rate=round(conversion_rate, 4),
                avg_order_value=round(avg_order_value, 2)
            )
            
            metrics_list.append(metrics)
        
        # 计算统计显著性
        self.calculate_statistical_significance(metrics_list)
        
        return metrics_list
    
    def calculate_statistical_significance(self, metrics_list: List[ExperimentMetrics]):
        """计算统计显著性"""
        if len(metrics_list) < 2:
            return
        
        # 找到控制组
        control_metrics = None
        for metrics in metrics_list:
            if metrics.variant_id == "control":
                control_metrics = metrics
                break
        
        if control_metrics is None:
            return
        
        # 对每个实验组进行统计检验
        for metrics in metrics_list:
            if metrics.variant_id == "control":
                continue
            
            # 点击率显著性检验
            if control_metrics.impressions > 0 and metrics.impressions > 0:
                # 使用卡方检验
                contingency_table = np.array([
                    [control_metrics.clicks, control_metrics.impressions - control_metrics.clicks],
                    [metrics.clicks, metrics.impressions - metrics.clicks]
                ])
                
                chi2, p_value_ctr, dof, expected = stats.chi2_contingency(contingency_table)
                
                # 计算置信区间
                confidence_level = 1 - p_value_ctr if p_value_ctr < 0.05 else 0.0
                
                metrics.p_value = round(p_value_ctr, 4)
                metrics.confidence_level = round(confidence_level, 4)
                metrics.statistical_significance = p_value_ctr < 0.05
                
                # 判断是否获胜（基于提升度）
                if metrics.ctr > control_metrics.ctr and p_value_ctr < 0.05:
                    metrics.is_winner = True
    
    def generate_demo_metrics(self, variant_id: str, date: str) -> ExperimentMetrics:
        """生成演示指标数据"""
        # 基础指标（根据变体不同有所差异）
        base_impressions = 1000
        base_clicks = 25
        base_conversions = 3
        base_gmv = 500.0
        
        # 根据变体调整效果
        if variant_id == "treatment_a":
            base_clicks = int(base_clicks * 1.15)  # 提升15%
            base_conversions = int(base_conversions * 1.20)  # 提升20%
            base_gmv *= 1.25
        elif variant_id == "treatment_b":
            base_clicks = int(base_clicks * 1.25)  # 提升25%
            base_conversions = int(base_conversions * 1.35)  # 提升35%
            base_gmv *= 1.40
        elif variant_id == "treatment_c":
            base_clicks = int(base_clicks * 1.30)  # 提升30%
            base_conversions = int(base_conversions * 1.45)  # 提升45%
            base_gmv *= 1.50
        
        # 添加随机噪声
        impressions = base_impressions + random.randint(-100, 100)
        clicks = base_clicks + random.randint(-5, 5)
        conversions = base_conversions + random.randint(-1, 1)
        gmv = base_gmv + random.uniform(-50, 50)
        
        # 计算衍生指标
        ctr = clicks / max(impressions, 1)
        conversion_rate = conversions / max(clicks, 1)
        avg_order_value = gmv / max(conversions, 1)
        
        return ExperimentMetrics(
            variant_id=variant_id,
            date=date,
            sample_size=random.randint(800, 1200),
            impressions=impressions,
            clicks=clicks,
            conversions=conversions,
            gmv=round(gmv, 2),
            ctr=round(ctr, 4),
            conversion_rate=round(conversion_rate, 4),
            avg_order_value=round(avg_order_value, 2),
            statistical_significance=random.choice([True, False]),
            confidence_level=random.uniform(0.85, 0.99),
            p_value=random.uniform(0.01, 0.10),
            is_winner=random.choice([True, False])
        )
    
    def get_experiment_results(self, experiment_id: str, days: int = 7) -> Dict:
        """获取实验结果"""
        try:
            if experiment_id not in self.active_experiments:
                return {"error": f"实验 {experiment_id} 不存在"}
            
            experiment = self.active_experiments[experiment_id]
            
            # 计算最近几天的指标
            end_date = datetime.now()
            start_date = end_date - timedelta(days=days-1)
            
            results = {
                "experiment_id": experiment_id,
                "experiment_name": experiment.name,
                "start_date": start_date.strftime("%Y-%m-%d"),
                "end_date": end_date.strftime("%Y-%m-%d"),
                "variants": [],
                "summary": {}
            }
            
            # 为每个变体计算指标
            for variant in experiment.variants:
                variant_results = {
                    "variant_id": variant.variant_id,
                    "name": variant.name,
                    "is_control": variant.is_control,
                    "daily_metrics": []
                }
                
                # 计算每日指标
                for i in range(days):
                    date = (start_date + timedelta(days=i)).strftime("%Y-%m-%d")
                    daily_metrics = self.calculate_metrics(experiment_id, date)
                    
                    for metrics in daily_metrics:
                        if metrics.variant_id == variant.variant_id:
                            variant_results["daily_metrics"].append(asdict(metrics))
                            break
                
                results["variants"].append(variant_results)
            
            # 计算汇总统计
            results["summary"] = self.calculate_summary_statistics(results["variants"])
            
            return results
            
        except Exception as e:
            logger.error(f"获取实验结果失败: {e}")
            return {"error": str(e)}
    
    def calculate_summary_statistics(self, variants_data: List[Dict]) -> Dict:
        """计算汇总统计"""
        summary = {
            "total_sample_size": 0,
            "best_variant": "",
            "improvement_over_control": {},
            "statistical_significance": {}
        }
        
        control_metrics = None
        best_variant = None
        best_ctr = 0
        
        for variant_data in variants_data:
            # 计算总样本量和平均指标
            total_sample_size = sum(day["sample_size"] for day in variant_data["daily_metrics"])
            avg_ctr = np.mean([day["ctr"] for day in variant_data["daily_metrics"]])
            avg_conversion_rate = np.mean([day["conversion_rate"] for day in variant_data["daily_metrics"]])
            total_gmv = sum(day["gmv"] for day in variant_data["daily_metrics"])
            
            summary["total_sample_size"] += total_sample_size
            
            # 找到控制组
            if variant_data["is_control"]:
                control_metrics = {
                    "ctr": avg_ctr,
                    "conversion_rate": avg_conversion_rate,
                    "gmv": total_gmv
                }
            
            # 找到最佳变体
            if avg_ctr > best_ctr:
                best_ctr = avg_ctr
                best_variant = variant_data["variant_id"]
            
            # 保存变体统计
            summary[variant_data["variant_id"]] = {
                "sample_size": total_sample_size,
                "avg_ctr": round(avg_ctr, 4),
                "avg_conversion_rate": round(avg_conversion_rate, 4),
                "total_gmv": round(total_gmv, 2)
            }
        
        summary["best_variant"] = best_variant
        
        # 计算相对于控制组的提升
        if control_metrics:
            for variant_data in variants_data:
                if not variant_data["is_control"]:
                    variant_id = variant_data["variant_id"]
                    variant_avg_ctr = summary[variant_id]["avg_ctr"]
                    
                    if control_metrics["ctr"] > 0:
                        improvement = (variant_avg_ctr - control_metrics["ctr"]) / control_metrics["ctr"] * 100
                        summary["improvement_over_control"][variant_id] = round(improvement, 2)
        
        return summary
    
    def save_results_to_db(self, results: Dict):
        try:
            # 将结果转换为DataFrame并保存
            results_json = json.dumps(results, ensure_ascii=False)
            results_df = pd.DataFrame([{
                'experiment_id': results['experiment_id'],
                'results_data': results_json,
                'created_at': datetime.now().isoformat()
            }])
            
            results_df.to_sql('experiment_results', self.conn, if_exists='append', index=False)
            logger.info(f"实验结果已保存: {results['experiment_id']}")
            
        except Exception as e:
            logger.error(f"保存实验结果失败: {e}")
    
    def get_real_time_metrics(self, experiment_id: str) -> Dict:
        try:
            # 获取今天的数据
            today = datetime.now().strftime("%Y-%m-%d")
            daily_metrics = self.calculate_metrics(experiment_id, today)
            
            real_time_data = {
                "experiment_id": experiment_id,
                "timestamp": datetime.now().isoformat(),
                "today_metrics": [asdict(metrics) for metrics in daily_metrics],
                "traffic_distribution": self.get_traffic_distribution(experiment_id),
                "alert_status": self.check_alert_conditions(experiment_id, daily_metrics)
            }
            
            return real_time_data
            
        except Exception as e:
            logger.error(f"获取实时指标失败: {e}")
            return {"error": str(e)}
    
    def get_traffic_distribution(self, experiment_id: str) -> Dict:
        if experiment_id not in self.active_experiments:
            return {}
        
        experiment = self.active_experiments[experiment_id]
        distribution = {}
        
        for variant in experiment.variants:
            assignment_count = sum(1 for assign_key in self.user_assignments.keys() 
                                 if experiment_id in assign_key and self.user_assignments[assign_key] == variant.variant_id)
            distribution[variant.variant_id] = {
                "name": variant.name,
                "allocation": variant.traffic_allocation,
                "actual_users": assignment_count
            }
        
        return distribution
    
    def check_alert_conditions(self, experiment_id: str, metrics: List[ExperimentMetrics]) -> Dict:
        alerts = {
            "has_alerts": False,
            "alerts": []
        }
        
        for metrics in metrics:
            # 检查点击率异常
            if metrics.ctr < 0.01:  # CTR低于1%
                alerts["has_alerts"] = True
                alerts["alerts"].append({
                    "type": "low_ctr",
                    "variant": metrics.variant_id,
                    "value": metrics.ctr,
                    "threshold": 0.01,
                    "message": f"变体 {metrics.variant_id} 的CTR过低: {metrics.ctr}"
                })
            
            # 检查转化率异常
            if metrics.conversion_rate < 0.001:  # 转化率低于0.1%
                alerts["has_alerts"] = True
                alerts["alerts"].append({
                    "type": "low_conversion",
                    "variant": metrics.variant_id,
                    "value": metrics.conversion_rate,
                    "threshold": 0.001,
                    "message": f"变体 {metrics.variant_id} 的转化率过低: {metrics.conversion_rate}"
                })
            
            # 检查样本量不足
            if metrics.sample_size < 100:  # 样本量小于100
                alerts["has_alerts"] = True
                alerts["alerts"].append({
                    "type": "insufficient_sample",
                    "variant": metrics.variant_id,
                    "value": metrics.sample_size,
                    "threshold": 100,
                    "message": f"变体 {metrics.variant_id} 的样本量不足: {metrics.sample_size}"
                })
        
        return alerts
    
    def generate_demo_experiments(self):
        logger.info("生成演示实验数据...")
        
        # 创建简单的演示实验
        demo_experiment = ExperimentConfig(
            experiment_id="demo_experiment",
            name="演示A/B测试",
            description="这是一个演示用的A/B测试",
            start_date=datetime.now().strftime("%Y-%m-%d"),
            end_date=(datetime.now() + timedelta(days=7)).strftime("%Y-%m-%d"),
            variants=[
                ExperimentVariant(
                    variant_id="control",
                    name="控制组",
                    description="传统推荐算法",
                    traffic_allocation=0.5,
                    algorithm_config={"algorithm": "baseline"},
                    is_control=True
                ),
                ExperimentVariant(
                    variant_id="treatment",
                    name="实验组",
                    description="新推荐算法",
                    traffic_allocation=0.5,
                    algorithm_config={"algorithm": "new_algorithm"}
                )
            ],
            metrics_to_track=["ctr", "conversion_rate"],
            min_sample_size=100
        )
        
        self.active_experiments = {"demo_experiment": demo_experiment}
        
        # 生成演示数据
        self.behaviors_df = pd.DataFrame()
        self.recommendations_df = pd.DataFrame()
        self.ab_test_df = pd.DataFrame()
        
        logger.info("演示实验数据生成完成")

# 全局A/B测试框架实例
ab_testing_framework = None

def get_ab_testing_framework() -> EnhancedABTestingFramework:
    global ab_testing_framework
    if ab_testing_framework is None:
        ab_testing_framework = EnhancedABTestingFramework()
    return ab_testing_framework

if __name__ == "__main__":
    # 测试A/B测试框架
    framework = get_ab_testing_framework()
    
    # 测试用户分配
    test_user_id = "user_001"
    experiment_id = "rec_algo_test_2024"
    
    variant = framework.get_user_variant(test_user_id, experiment_id)
    print(f"用户 {test_user_id} 被分配到变体: {variant}")
    
    # 测试事件跟踪
    framework.track_event(test_user_id, experiment_id, "impression", "product_001")
    framework.track_event(test_user_id, experiment_id, "click", "product_001")
    
    # 获取实验结果
    results = framework.get_experiment_results(experiment_id, days=7)
    print(f"\n实验结果:")
    print(f"实验名称: {results['experiment_name']}")
    print(f"变体数量: {len(results['variants'])}")
    
    if 'summary' in results:
        print(f"最佳变体: {results['summary']['best_variant']}")
        print(f"总样本量: {results['summary']['total_sample_size']}")
    
    # 获取实时指标
    real_time = framework.get_real_time_metrics(experiment_id)
    print(f"\n实时指标:")
    print(f"今日变体数量: {len(real_time['today_metrics'])}")
    print(f"告警状态: {real_time['alert_status']['has_alerts']}")