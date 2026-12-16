"""记忆异步作业：提取、整理（Dream）与保留清理。

提取与整理分别由 JetStream 消费者按任务 ID 认领，回合结束也可优先就地提取。
Memory Worker 随 lifespan 启停，负责低频补发消息与 Redis 周期锁保护的保留清理。
模型调用由 actions.py 编排，模型调用期间不占用数据库会话。
"""
