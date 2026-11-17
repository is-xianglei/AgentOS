"""运行时的事务脚本（docs/short-transaction-design.md §3.1）：跨域的写脚本与读脚本，属数据层（R1～R8）。

动作层（runtime 其余模块）只经工作单元网关执行这里的脚本；脚本之间按「Service 调 Service」组合。
"""
