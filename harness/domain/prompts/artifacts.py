"""模型请求中用于标识附件的文字。"""

DOCUMENT_ATTACHMENT = (
    "附件「{filename}」（ID: {artifact_id}），需要查看内容时请调用 "
    "read_artifact 工具。"
)
IMAGE_ATTACHMENT = "图片附件「{filename}」（ID: {artifact_id}）"
