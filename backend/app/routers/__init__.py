"""业务路由汇总：所有模块共用一套资源路由，由领域服务完成分派。"""
from __future__ import annotations

from app.routers import quota, resource

# 专用路由必须排在通用 /api/{module} 之前，否则 /api/quota/... 会被动态路径抢先匹配。
ROUTERS = [quota, resource]
