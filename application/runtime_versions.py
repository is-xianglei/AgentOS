"""工程登记的 SDK 包版本与其安装目录、握手版本。"""

# 早期 1.0.1 包内置动画依赖，但工程引用的目录和 SDK 声明的版本已是 1.1.0。
# 始终按登记版本读取原包、核对摘要，不能拿新版包替换旧应用的依赖。
RUNTIME_SDK_VERSIONS = {
    "1.0.0": "1.0.0",
    "1.0.1": "1.1.0",
    "1.1.0": "1.1.0",
    "1.2.0": "1.2.0",
}
SUPPORTED_RUNTIME_SDK_VERSIONS = frozenset(RUNTIME_SDK_VERSIONS)
