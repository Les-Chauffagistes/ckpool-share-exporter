from pydantic import model_validator
from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    db_name: str
    db_host: str
    db_password: str
    db_user: str
    base_log_dir: str
    pool_instance_name: str
    bitbot_api_url: str
    bitbot_api_key: str

    # Fenetre de calcul de la repartition, alignee sur l'ancien script.
    distribution_window_days: int = 14

    # Fenetre d'ingestion: au-dela, un sharelog n'est plus surveille. Doit
    # rester >= distribution_window_days, la marge absorbant un retard
    # d'ingestion (exporteur arrete, reprise de fichiers en attente) sans que
    # des shares encore dans la fenetre de calcul cessent d'etre suivies.
    #
    # Le validateur ci-dessous ne controle que la borne basse. La borne haute est
    # le start_offset du CAgg horaire (17 jours, code en dur dans
    # 002_hypertables.sql) et n'est verifiee par rien : monter cette valeur
    # au-dela de 16 sans toucher a 002 fait disparaitre des donnees de l'agregat,
    # sans erreur.
    monitor_window_days: int = 16

    # Diagnostic: tracemalloc + log des plus fortes croissances (workers.memory_profiler).
    # Ralentit le processus: staging uniquement.
    memory_profile: bool = False
    # Diagnostic leger (RSS, mallinfo2, objets Python) sans tracemalloc.
    memory_native_log: bool = False

    # Au-dela, release_processing_sharelogs remet en PENDING un fichier reste en PROCESSING.
    processing_timeout_seconds: int = 300

    # share_shipper: au premier deploiement (aucun curseur), True rejoue les deux
    # blocs actifs depuis 0; False demarre a la taille courante des fichiers.
    share_shipper_backfill: bool = False

    # Marge du watermark au repos: decalage tolere entre createdate et l'ecriture
    # effective de la ligne dans le sharelog.
    share_shipper_margin_seconds: float = 2.0

    model_config = {"env_file": ".env", "extra": "allow", "secrets_dir": "/run/secrets"}

    @model_validator(mode = "after")
    def _windows_are_consistent(self):
        if self.monitor_window_days < self.distribution_window_days:
            raise ValueError(
                "monitor_window_days doit etre >= distribution_window_days, sinon des "
                "sharelogs cessent d'etre suivis alors que leurs shares comptent encore"
            )
        return self


settings = Settings()  # type: ignore[call-arg]
