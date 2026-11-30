"""会话沙箱域：会话到沙箱的绑定、命令账本、完成通知与销毁 outbox（docs/sandbox-design.md 第 7 节）。

驱动（cube、host）在 harness/adapters/sandbox，编排在 harness/app/sandbox.py；本包不做网络 I/O。
"""
