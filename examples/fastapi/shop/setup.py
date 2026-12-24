"""Makes the shop's cluster, once: ``python -m shop.setup``.

Run it with the Windows account that the shop will run as, because the key that
opens the cluster belongs to this account.
"""

import senorita

from .settings import Settings


def main() -> None:
    settings = Settings.from_environment()
    key = senorita.Encryption("keyring")
    with senorita.open_cluster(settings.data, create=True, encryption=key) as cluster:
        # A second recovery key would replace the first one.
        if cluster.encryption.status()["recovery_key"]:
            raise SystemExit(f"{settings.data} is set up already")
        print("The recovery key opens the data if this account or this machine is lost.")
        print("It is shown only this once. Keep it somewhere else:")
        print(cluster.encryption.create_recovery_key())


if __name__ == "__main__":
    main()
