from re import compile, IGNORECASE, VERBOSE
from typing import List, Dict, Any
from pathlib import Path

from sdk.ghost_downloader_sdk.interfaces import IParser
from sdk.ghost_downloader_sdk.models import StageDefinition, DisplayIntent

class HttpParser(IParser):
    """
    A generic parser that handles direct HTTP/HTTPS download links.
    It acts as a fallback when no other specialized parser can handle a URL.
    """
    URL_PATTERN = compile(r"""
        ^
        (https?://)                                                         # 协议
        (?:
            \S+ (?::\S*)? @                                                 # 用户信息 e.g., user:pass@
        )?
        (   
            \[                                                              # a. IPv6
                (?:
                    (?:[0-9a-f]{1,4}:){7}[0-9a-f]{1,4}
                    |
                    (?!.*::.*::)
                        (?:
                            (?:[0-9a-f]{1,4}:){0,6}[0-9a-f]{1,4}
                        )?
                        ::
                        (?:
                            (?:[0-9a-f]{1,4}:){0,6}[0-9a-f]{1,4}
                        )?
                    |
                    # IPv4 映射
                    (?:(?:[0-9a-f]{1,4}:){6})?
                    (?:(?:25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.){3}
                    (?:25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)
                )
            ]
            |
            (?:
                (?:25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?) \.
            ){3}
            (?:25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)                        # b.IP 地址
            |
            localhost                                                       # c. Localhost
            |                                                               # d.域名
            (?: (?:[a-z¡-￿0-9]-*)*[a-z¡-￿0-9]+ | xn--[a-z0-9-]+ )           # 域名标签 (e.g., "example", "xn--ls8h", "你好")
            (?: \. (?: (?:[a-z¡-￿0-9]-*)*[a-z¡-￿0-9]+ | xn--[a-z0-9-]+ ) )* # 后续子域名
            ( \. (?: [a-z¡-￿]{2,} | xn--[a-z0-9-]+ ) )                      # 顶级域名
            |
        )
        (?::\d{2,5})?                                                       # 端口
        (?:/ \S*)?                                                          # 路径
        $
        """, VERBOSE | IGNORECASE)

    def canHandle(self, url: str) -> bool:
        """Checks if the URL is a standard HTTP or HTTPS link."""
        return self.URL_PATTERN.match(url) is not None

    async def parseUrl(self, url: str, initialConfigOverrides: Dict[str, Any]) -> Dict[str, Any]:
        """
        Parses a direct HTTP/HTTPS URL and returns a result with initial stages
        and configuration options.
        """
        # Create a default stage for downloading the file
        proxy = initialConfigOverrides.get("server", None)

        stage = StageDefinition(
            id="download",
            name="Download File",
            description="Download the file from the provided URL.",
            displayIntent=DisplayIntent.DOWNLOAD,
            config={
                "url": url,
                "outputPath": str(Path.home() / "Downloads" / Path(url).name)
            }
        )

        return {
            "initialStages": [stage],
            "configOptions": initialConfigOverrides
        }