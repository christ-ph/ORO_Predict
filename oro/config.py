import os
from pathlib import Path
from dataclasses import dataclass

@dataclass(frozen=True)
class Settings:
    database_url: str = 'sqlite:///var/oro.db'
    artifacts: Path = Path('var/artifacts')
    jwt_secret: str = ''
    jwt_issuer: str = 'oro'
    jwt_audience: str = 'oro-prediction'
    upstream_url: str = ''
    upstream_token: str = ''
    max_stale_hours: int = 48
    drift_threshold: float = 0.25
    min_improvement: float = 0.05
    @classmethod
    def from_env(cls):
        return cls(database_url=os.getenv('DATABASE_URL','sqlite:///var/oro.db'), artifacts=Path(os.getenv('ARTIFACT_DIR','var/artifacts')), jwt_secret=os.getenv('JWT_SECRET',''), jwt_issuer=os.getenv('JWT_ISSUER','oro'), jwt_audience=os.getenv('JWT_AUDIENCE','oro-prediction'), upstream_url=os.getenv('UPSTREAM_URL',''), upstream_token=os.getenv('UPSTREAM_TOKEN',''), max_stale_hours=int(os.getenv('MAX_STALE_HOURS','48')), drift_threshold=float(os.getenv('DRIFT_THRESHOLD','0.25')), min_improvement=float(os.getenv('MIN_IMPROVEMENT','0.05')))
