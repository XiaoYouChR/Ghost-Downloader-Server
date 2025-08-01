import asyncio
import sys
from pathlib import Path

import typer
from loguru import logger
import uvicorn

from app.infrastructure.database import Database
from app.infrastructure.plugin.plugin_service import UnifiedPluginService
from app.infrastructure.config_service import ConfigService
from app.core.engine import CoreEngine
from app.core.worker_manager import WorkerManager
from app.core.middleware import Middleware
from app.api.gateway import createApp


def setupLogging(logLevel: str):
    """Configures the Loguru logger."""
    logger.remove()
    logger.add(
        sys.stderr,
        level=logLevel.upper(),
    )
    logger.info(f"Logger configured with level: {logLevel}")


async def runServer(
    host: str, port: int, dataDir: Path, maxConcurrentWorkers: int, logLevel: str
):
    """
    Initializes and runs all services for the Ghost Downloader Server.
    """
    setupLogging(logLevel)
    dataDir.mkdir(parents=True, exist_ok=True)
    dbPath = dataDir / "gd3.db"
    featuresDir = dataDir / "features"
    featuresDir.mkdir(exist_ok=True)

    logger.info(f"Using data directory: {dataDir}")

    # 按依赖顺序初始化所有后台服务
    logger.info("Initializing backend services...")

    db = Database(dbPath=str(dbPath))
    await db.connect()

    pluginService = UnifiedPluginService(featureDir=str(featuresDir))
    pluginService.loadPlugins()

    configService = ConfigService(db=db, pluginService=pluginService)
    await configService.initialize()

    maxWorkers = (
        configService.getEffectiveConfig("server.max_concurrent_workers")
        or maxConcurrentWorkers
    )

    workerManager = WorkerManager(maxConcurrentWorkers=maxWorkers)
    coreEngine = CoreEngine(
        db=db,
        workerManager=workerManager,
        pluginService=pluginService,
        configService=configService,
    )
    middleware = Middleware(pluginService=pluginService, coreEngine=coreEngine)

    # 创建并配置 FastAPI 应用
    logger.info("Creating FastAPI application...")
    fastApiApp = createApp(
        middleware=middleware,
        coreEngine=coreEngine,
        pluginService=pluginService,
        configService=configService,
    )

    # 启动 FastAPI 服务器
    config = uvicorn.Config(fastApiApp, host=host, port=port)
    server = uvicorn.Server(config)

    logger.info(f"Starting API server at http://{host}:{port}")

    try:
        await server.serve()
    finally:
        logger.info("Shutting down services...")
        await db.close()
        logger.info("Application shut down gracefully.")


cliApp = typer.Typer(name="Ghost Downloader Server")


@cliApp.command()
def start(
    host: str = typer.Option("127.0.0.1", help="The host to bind the API server to."),
    port: int = typer.Option(8000, help="The port to run the API server on."),
    data_dir: Path = typer.Option(
        Path.home() / ".gd3",
        help="The root directory for all application data (database, plugins).",
        writable=True,
        resolve_path=True,
    ),
    max_concurrent_workers: int = typer.Option(
        5,
        "--workers",
        "-w",
        help="Maximum number of concurrent workers for executing tasks.",
    ),
    log_level: str = typer.Option(
        "INFO",
        "--log-level",
        help="Set the logging level (DEBUG, INFO, WARNING, ERROR).",
    ),
):

    asyncio.run(runServer(host, port, data_dir, max_concurrent_workers, log_level))


if __name__ == "__main__":
    isCompiled = "__compiled__" in globals()

    if isCompiled:
        cliApp()
    else:
        logger.info("No CLI command detected, running in direct/debug mode.")

        debugDataDir = Path("./.debug_data").resolve()

        asyncio.run(
            runServer(
                host="127.0.0.1",
                port=8001,
                dataDir=debugDataDir,
                maxConcurrentWorkers=5,
                logLevel="DEBUG",
            )
        )
