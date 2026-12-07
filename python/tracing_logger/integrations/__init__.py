"""可选生态集成.

模块按需导入，核心包不会因为安装 integrations 子包而加载第三方依赖.
"""

from tracing_logger.integrations.logging import (
    TracingHandler,
    install_stdlib_bridge,
    uninstall_stdlib_bridge,
)

__all__ = (
    "TracingHandler",
    "install_stdlib_bridge",
    "uninstall_stdlib_bridge",
)
