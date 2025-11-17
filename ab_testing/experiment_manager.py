#!/usr/bin/env python3
# -*- coding: utf-8 -*-
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
import pandas as pd
import numpy as np
from scipy import stats
import matplotlib.pyplot as plt
import seaborn as sns
from datetime import datetime, timedelta
import json
import uuid
import logging
from typing import Dict, List, Optional, Tuple

# 配置日志
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

class EnhancedExperiment:
    
    def __init__(self, experiment_id: str, name: str, description: str, 
                 algorithms: Dict[str, str], metrics: List[str]):
        self.experiment_id = experiment_id
        self.name = name
        self.description = description
        self.algorithms = algorithms  # {algorithm_name: algorithm_config}
        self.metrics = metrics
        self.start_time = None
        self.end_time = None
        self.status = 'created'  # created, running, completed, paused
        self.user_groups = {}
        self.results = {}
        
        # 实验配置
        self.traffic_allocation = 1.0  # 流量分配比例
        self.group_ratios = self._calculate_group_ratios()
        
        # 统计检验配置
        self.significance_level = 0.05
        self.min_sample_size = 1000  # 最小样本量
        
    def _calculate_group_ratios(self) -> Dict[str, float]:
        n_groups = len(self.algorithms)
        if n_groups == 0:
            return {}
        
        # 默认均匀分配
        ratio = 1.0 / n_groups
        return {algorithm: ratio for algorithm in self.algorithms}
    
    def assign_user_to_group(self, user_id: str) -> str:
        if not self.algorithms:
            return 'control'
        
        # 使用哈希算法确保一致性分配
        hash_value = hash(user_id + self.experiment_id) % 10000
        cumulative_prob = 0
        
        for algorithm, ratio in self.group_ratios.items():
            cumulative_prob += ratio * 10000
            if hash_value < cumulative_prob:
                return algorithm
        
        # 默认返回第一个算法
        return list(self.algorithms.keys())[0]
    
    def start_experiment(self):
        self.start_time = datetime.now()
        self.status = 'running'
        logging.info(f"实验 {self.name} 已开始")
    
    def stop_experiment(self):
        self.end_time = datetime.now()
        self.status = 'completed'
        logging.info(f"实验 {self.name} 已结束")
    
    def record_event(self, user_id: str, event_type: str, event_data: Dict):
        if self.status != 'running':
            return
        
        # 确定用户所在组
        if user_id not in self.user_groups:
            group = self.assign_user_to_group(user_id)
            self.user_groups[user_id] = group
        else:
            group = self.user_groups[user_id]
        
        # 记录事件
        event_key = f"{group}:{event_type}"
        if event_key not in self.results:
            self.results[event_key] = []
        
        self.results[event_key].append({
            'user_id': user_id,
            'timestamp': datetime.now().isoformat(),
            'event_data': event_data
        })

class EnhancedExperimentManager:
    
    def __init__(self, spark_session: SparkSession):
        self.spark = spark_session
        self.experiments = {}
        self.metric_calculators = {
            'ctr': self._calculate_ctr,
            'conversion_rate': self._calculate_conversion_rate,
            'gmv': self._calculate_gmv,
            'average_order_value': self._calculate_aov,
            'user_retention': self._calculate_user_retention,
            'click_through_rate': self._calculate_click_through_rate
        }
        
    def create_experiment(self, name: str, description: str, 
                         algorithms: Dict[str, str], metrics: List[str]) -> str:
        experiment_id = str(uuid.uuid4())
        experiment = EnhancedExperiment(
            experiment_id=experiment_id,
            name=name,
            description=description,
            algorithms=algorithms,
            metrics=metrics
        )
        
        self.experiments[experiment_id] = experiment
        logging.info(f"创建实验: {name} (ID: {experiment_id})")
        
        return experiment_id
    
    def start_experiment(self, experiment_id: str):
        if experiment_id in self.experiments:
            self.experiments[experiment_id].start_experiment()
    
    def stop_experiment(self, experiment_id: str):
        if experiment_id in self.experiments:
            self.experiments[experiment_id].stop_experiment()
    
    def analyze_experiment_results(self, experiment_id: str, 
                                 behavior_data_path: str) -> Dict:
        if experiment_id not in self.experiments:
            return {"error": "实验不存在"}
        
        experiment = self.experiments[experiment_id]
        
        # 加载行为数据
        behavior_df = self.spark.read.parquet(behavior_data_path)
        
        # 过滤实验期间的数据
        if experiment.start_time:
            behavior_df = behavior_df.filter(
                col('timestamp') >= experiment.start_time.isoformat()
            )
        if experiment.end_time:
            behavior_df = behavior_df.filter(
                col('timestamp') <= experiment.end_time.isoformat()
            )
        
        # 计算关键指标
        results = {}
        for metric in experiment.metrics:
            if metric in self.metric_calculators:
                metric_results = self.metric_calculators[metric](
                    behavior_df, experiment
                )
                results[metric] = metric_results
        
        # 统计显著性检验
        significance_results = self._perform_statistical_tests(results, experiment)
        results['statistical_significance'] = significance_results
        
        # 生成可视化报告
        self._generate_visualization_report(results, experiment)
        
        return results
    
    def _calculate_ctr(self, behavior_df, experiment: EnhancedExperiment) -> Dict:
        # 分组统计点击和展示
        ctr_results = {}
        
        for algorithm in experiment.algorithms:
            # 获取该算法组的用户
            group_users = [uid for uid, group in experiment.user_groups.items() 
                          if group == algorithm]
            
            if not group_users:
                ctr_results[algorithm] = {
                    'ctr': 0.0,
                    'clicks': 0,
                    'impressions': 0,
                    'sample_size': 0
                }
                continue
            
            # 过滤该组用户的行为
            group_behavior = behavior_df.filter(col('user_id').isin(group_users))
            
            # 计算点击和展示
            impressions = group_behavior.filter(
                col('behavior_type') == 'view'
            ).count()
            
            clicks = group_behavior.filter(
                col('behavior_type') == 'click'
            ).count()
            
            ctr = clicks / impressions if impressions > 0 else 0.0
            
            ctr_results[algorithm] = {
                'ctr': ctr,
                'clicks': clicks,
                'impressions': impressions,
                'sample_size': len(group_users)
            }
        
        return ctr_results
    
    def _calculate_conversion_rate(self, behavior_df, experiment: EnhancedExperiment) -> Dict:
        """计算转化率"""
        conversion_results = {}
        
        for algorithm in experiment.algorithms:
            group_users = [uid for uid, group in experiment.user_groups.items() 
                          if group == algorithm]
            
            if not group_users:
                conversion_results[algorithm] = {
                    'conversion_rate': 0.0,
                    'purchases': 0,
                    'sessions': 0,
                    'sample_size': 0
                }
                continue
            
            group_behavior = behavior_df.filter(col('user_id').isin(group_users))
            
            # 计算会话和购买
            sessions = group_behavior.select('session_id').distinct().count()
            purchases = group_behavior.filter(
                col('behavior_type') == 'purchase'
            ).count()
            
            conversion_rate = purchases / sessions if sessions > 0 else 0.0
            
            conversion_results[algorithm] = {
                'conversion_rate': conversion_rate,
                'purchases': purchases,
                'sessions': sessions,
                'sample_size': len(group_users)
            }
        
        return conversion_results
    
    def _calculate_gmv(self, behavior_df, experiment: EnhancedExperiment) -> Dict:
        """计算总交易额"""
        gmv_results = {}
        
        for algorithm in experiment.algorithms:
            group_users = [uid for uid, group in experiment.user_groups.items() 
                          if group == algorithm]
            
            if not group_users:
                gmv_results[algorithm] = {
                    'gmv': 0.0,
                    'total_amount': 0.0,
                    'transactions': 0,
                    'sample_size': 0
                }
                continue
            
            group_behavior = behavior_df.filter(col('user_id').isin(group_users))
            
            # 计算GMV
            purchases = group_behavior.filter(
                col('behavior_type') == 'purchase'
            )
            
            total_amount = purchases.agg(sum('total_amount')).collect()[0][0] or 0.0
            transactions = purchases.count()
            
            gmv_results[algorithm] = {
                'gmv': total_amount,
                'total_amount': total_amount,
                'transactions': transactions,
                'sample_size': len(group_users)
            }
        
        return gmv_results
    
    def _calculate_aov(self, behavior_df, experiment: EnhancedExperiment) -> Dict:
        """计算平均订单价值"""
        aov_results = {}
        
        for algorithm in experiment.algorithms:
            group_users = [uid for uid, group in experiment.user_groups.items() 
                          if group == algorithm]
            
            if not group_users:
                aov_results[algorithm] = {
                    'aov': 0.0,
                    'total_amount': 0.0,
                    'transactions': 0,
                    'sample_size': 0
                }
                continue
            
            group_behavior = behavior_df.filter(col('user_id').isin(group_users))
            
            purchases = group_behavior.filter(
                col('behavior_type') == 'purchase'
            )
            
            total_amount = purchases.agg(sum('total_amount')).collect()[0][0] or 0.0
            transactions = purchases.count()
            
            aov = total_amount / transactions if transactions > 0 else 0.0
            
            aov_results[algorithm] = {
                'aov': aov,
                'total_amount': total_amount,
                'transactions': transactions,
                'sample_size': len(group_users)
            }
        
        return aov_results
    
    def _calculate_user_retention(self, behavior_df, experiment: EnhancedExperiment) -> Dict:
        """计算用户留存率"""
        retention_results = {}
        
        # 这里简化实现，实际中需要更复杂的留存计算
        for algorithm in experiment.algorithms:
            group_users = [uid for uid, group in experiment.user_groups.items() 
                          if group == algorithm]
            
            if not group_users:
                retention_results[algorithm] = {
                    'retention_rate': 0.0,
                    'active_users': 0,
                    'total_users': 0,
                    'sample_size': 0
                }
                continue
            
            # 计算活跃用户（最近7天有行为的用户）
            recent_cutoff = (datetime.now() - timedelta(days=7)).isoformat()
            active_users = behavior_df.filter(
                (col('user_id').isin(group_users)) & 
                (col('timestamp') >= recent_cutoff)
            ).select('user_id').distinct().count()
            
            retention_rate = active_users / len(group_users) if group_users else 0.0
            
            retention_results[algorithm] = {
                'retention_rate': retention_rate,
                'active_users': active_users,
                'total_users': len(group_users),
                'sample_size': len(group_users)
            }
        
        return retention_results
    
    def _calculate_click_through_rate(self, behavior_df, experiment: EnhancedExperiment) -> Dict:
        """计算点击率（详细版本）"""
        ctr_results = {}
        
        for algorithm in experiment.algorithms:
            group_users = [uid for uid, group in experiment.user_groups.items() 
                          if group == algorithm]
            
            if not group_users:
                ctr_results[algorithm] = {
                    'ctr': 0.0,
                    'clicks': 0,
                    'impressions': 0,
                    'unique_clicks': 0,
                    'unique_users': 0,
                    'sample_size': 0
                }
                continue
            
            group_behavior = behavior_df.filter(col('user_id').isin(group_users))
            
            # 基础CTR
            impressions = group_behavior.filter(
                col('behavior_type') == 'view'
            ).count()
            clicks = group_behavior.filter(
                col('behavior_type') == 'click'
            ).count()
            ctr = clicks / impressions if impressions > 0 else 0.0
            
            # 唯一用户点击
            unique_clicks = group_behavior.filter(
                col('behavior_type') == 'click'
            ).select('user_id').distinct().count()
            
            unique_users = len(group_users)
            
            ctr_results[algorithm] = {
                'ctr': ctr,
                'clicks': clicks,
                'impressions': impressions,
                'unique_clicks': unique_clicks,
                'unique_users': unique_users,
                'sample_size': len(group_users)
            }
        
        return ctr_results
    
    def _perform_statistical_tests(self, results: Dict, experiment: EnhancedExperiment) -> Dict:
        """执行统计显著性检验"""
        significance_results = {}
        
        # 获取对照组（第一个算法）
        control_algorithm = list(experiment.algorithms.keys())[0]
        
        for metric, metric_results in results.items():
            if control_algorithm not in metric_results:
                continue
                
            control_value = metric_results[control_algorithm].get(metric.split('_')[0], 0)
            control_sample = metric_results[control_algorithm].get('sample_size', 0)
            
            significance_results[metric] = {}
            
            for algorithm, algorithm_results in metric_results.items():
                if algorithm == control_algorithm:
                    significance_results[metric][algorithm] = {
                        'p_value': 1.0,
                        'significant': False,
                        'effect_size': 0.0,
                        'confidence_interval': (0, 0)
                    }
                    continue
                
                treatment_value = algorithm_results.get(metric.split('_')[0], 0)
                treatment_sample = algorithm_results.get('sample_size', 0)
                
                # 执行t检验
                try:
                    # 简化的t检验实现
                    if control_sample > 30 and treatment_sample > 30:
                        # 计算t统计量
                        pooled_std = np.sqrt(
                            (control_value * (1 - control_value) / control_sample) + 
                            (treatment_value * (1 - treatment_value) / treatment_sample)
                        )
                        
                        if pooled_std > 0:
                            t_stat = (treatment_value - control_value) / pooled_std
                            p_value = 2 * (1 - stats.t.cdf(abs(t_stat), 
                                                          control_sample + treatment_sample - 2))
                        else:
                            p_value = 1.0
                        
                        significant = p_value < experiment.significance_level
                        effect_size = (treatment_value - control_value) / control_value if control_value > 0 else 0
                        
                        significance_results[metric][algorithm] = {
                            'p_value': p_value,
                            'significant': significant,
                            'effect_size': effect_size,
                            'confidence_interval': self._calculate_confidence_interval(
                                treatment_value, treatment_sample
                            )
                        }
                    else:
                        significance_results[metric][algorithm] = {
                            'p_value': 1.0,
                            'significant': False,
                            'effect_size': 0.0,
                            'confidence_interval': (0, 0),
                            'note': '样本量不足'
                        }
                        
                except Exception as e:
                    logging.error(f"统计检验失败: {e}")
                    significance_results[metric][algorithm] = {
                        'p_value': 1.0,
                        'significant': False,
                        'effect_size': 0.0,
                        'confidence_interval': (0, 0),
                        'error': str(e)
                    }
        
        return significance_results
    
    def _calculate_confidence_interval(self, proportion: float, sample_size: int, 
                                     confidence_level: float = 0.95) -> Tuple[float, float]:
        """计算置信区间"""
        if sample_size == 0:
            return (0, 0)
        
        z_score = stats.norm.ppf(1 - (1 - confidence_level) / 2)
        margin_error = z_score * np.sqrt(proportion * (1 - proportion) / sample_size)
        
        lower_bound = max(0, proportion - margin_error)
        upper_bound = min(1, proportion + margin_error)
        
        return (lower_bound, upper_bound)
    
    def _generate_visualization_report(self, results: Dict, experiment: EnhancedExperiment):
        try:
            # 设置绘图风格
            plt.style.use('seaborn-v0_8')
            sns.set_palette("husl")
            
            # 创建图表
            fig, axes = plt.subplots(2, 2, figsize=(15, 12))
            fig.suptitle(f'A/B测试结果报告 - {experiment.name}', fontsize=16)
            
            # 指标对比图
            self._plot_metric_comparison(axes[0, 0], results, experiment)
            
            # 样本量分布图
            self._plot_sample_distribution(axes[0, 1], results, experiment)
            
            # 效应大小图
            self._plot_effect_sizes(axes[1, 0], results, experiment)
            
            # 统计显著性图
            self._plot_statistical_significance(axes[1, 1], results, experiment)
            
            plt.tight_layout()
            
            # 保存图表
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            filename = f"ab_test_report_{experiment.experiment_id}_{timestamp}.png"
            plt.savefig(filename, dpi=300, bbox_inches='tight')
            plt.close()
            
            logging.info(f"可视化报告已保存: {filename}")
            
        except Exception as e:
            logging.error(f"生成可视化报告失败: {e}")
    
    def _plot_metric_comparison(self, ax, results: Dict, experiment: EnhancedExperiment):
        metrics_data = {}
        
        for metric, metric_results in results.items():
            if 'statistical_significance' in metric:
                continue
            
            for algorithm, algorithm_results in metric_results.items():
                if algorithm not in metrics_data:
                    metrics_data[algorithm] = {}
                
                metric_value = algorithm_results.get(metric.split('_')[0], 0)
                metrics_data[algorithm][metric] = metric_value
        
        # 转换为DataFrame
        df = pd.DataFrame(metrics_data).T
        df.plot(kind='bar', ax=ax)
        ax.set_title('关键指标对比')
        ax.set_ylabel('指标值')
        ax.legend(bbox_to_anchor=(1.05, 1), loc='upper left')
        ax.tick_params(axis='x', rotation=45)
    
    def _plot_sample_distribution(self, ax, results: Dict, experiment: EnhancedExperiment):
        sample_sizes = {}
        
        for metric, metric_results in results.items():
            if 'statistical_significance' in metric:
                continue
            
            for algorithm, algorithm_results in metric_results.items():
                sample_size = algorithm_results.get('sample_size', 0)
                if algorithm not in sample_sizes:
                    sample_sizes[algorithm] = sample_size
        
        algorithms = list(sample_sizes.keys())
        sizes = list(sample_sizes.values())
        
        ax.bar(algorithms, sizes, color=sns.color_palette("husl", len(algorithms)))
        ax.set_title('实验组样本量分布')
        ax.set_ylabel('样本量')
        ax.tick_params(axis='x', rotation=45)
        
        # 添加数值标签
        for i, v in enumerate(sizes):
            ax.text(i, v + max(sizes)*0.01, str(v), ha='center', va='bottom')
    
    def _plot_effect_sizes(self, ax, results: Dict, experiment: EnhancedExperiment):
        effect_sizes = {}
        
        if 'statistical_significance' in results:
            significance_results = results['statistical_significance']
            
            for metric, metric_results in significance_results.items():
                for algorithm, algorithm_results in metric_results.items():
                    if algorithm == list(experiment.algorithms.keys())[0]:
                        continue
                    
                    effect_size = algorithm_results.get('effect_size', 0)
                    if algorithm not in effect_sizes:
                        effect_sizes[algorithm] = {}
                    
                    effect_sizes[algorithm][metric] = effect_size
        
        if effect_sizes:
            df = pd.DataFrame(effect_sizes).T
            df.plot(kind='bar', ax=ax)
            ax.set_title('效应大小对比')
            ax.set_ylabel('效应大小')
            ax.axhline(y=0, color='red', linestyle='--', alpha=0.7)
            ax.legend(bbox_to_anchor=(1.05, 1), loc='upper left')
            ax.tick_params(axis='x', rotation=45)
    
    def _plot_statistical_significance(self, ax, results: Dict, experiment: EnhancedExperiment):
        p_values = {}
        
        if 'statistical_significance' in results:
            significance_results = results['statistical_significance']
            
            for metric, metric_results in significance_results.items():
                for algorithm, algorithm_results in metric_results.items():
                    if algorithm == list(experiment.algorithms.keys())[0]:
                        continue
                    
                    p_value = algorithm_results.get('p_value', 1.0)
                    if algorithm not in p_values:
                        p_values[algorithm] = {}
                    
                    p_values[algorithm][metric] = p_value
        
        if p_values:
            df = pd.DataFrame(p_values).T
            df.plot(kind='bar', ax=ax)
            ax.set_title('统计显著性 (p值)')
            ax.set_ylabel('p值')
            ax.axhline(y=experiment.significance_level, color='red', 
                      linestyle='--', label=f'显著性水平 ({experiment.significance_level})')
            ax.legend(bbox_to_anchor=(1.05, 1), loc='upper left')
            ax.tick_params(axis='x', rotation=45)

def main():
    # 创建Spark会话
    spark = SparkSession.builder \
        .appName("EnhancedABTesting") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()
    
    # 创建实验管理器
    experiment_manager = EnhancedExperimentManager(spark)
    
    # 定义推荐算法
    algorithms = {
        'control': '传统协同过滤算法',
        'treatment_1': '增强版协同过滤算法',
        'treatment_2': '实时行为融合算法'
    }
    
    # 定义评估指标
    metrics = [
        'ctr',
        'conversion_rate', 
        'gmv',
        'average_order_value',
        'user_retention'
    ]
    
    # 创建实验
    experiment_id = experiment_manager.create_experiment(
        name="推荐算法优化A/B测试",
        description="比较不同推荐算法在电商场景下的效果",
        algorithms=algorithms,
        metrics=metrics
    )
    
    # 开始实验
    experiment_manager.start_experiment(experiment_id)
    
    logging.info("A/B测试实验已启动")
    
    # 这里可以添加实际的数据处理逻辑
    # experiment_manager.analyze_experiment_results(experiment_id, "path/to/behavior/data")
    
    # 停止实验
    experiment_manager.stop_experiment(experiment_id)
    
    spark.stop()

if __name__ == "__main__":
    main()