package io.github.slg1119.rabbitmq.ide

fun messageFileName(title: String, extension: String): String {
    val safe = title.filterNot { it.isISOControl() || it in "/\\:*?\"<>|" }.trim().trim('.').take(200).trimEnd()
    return "${safe.ifEmpty { "message" }}.$extension"
}
