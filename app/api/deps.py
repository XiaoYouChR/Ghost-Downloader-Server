from fastapi import Request


def getMiddleware(request: Request):
    return request.app.state.middleware


def getCoreEngine(request: Request):
    return request.app.state.coreEngine


def getPluginService(request: Request):
    return request.app.state.pluginService


def getConfigService(request: Request):
    return request.app.state.configService
