# Notes d'Infrastructure et d'Environnement

## Machine de développement
- OS : Windows 11
- RAM totale : [A COMPLETER] Go → allouée à Docker (`.wslconfig`) : 16 Go
- CPU : 4 cœurs alloués à WSL2
- Terminal de travail : Ubuntu (WSL2) dans `/home/abdel/telecom-bda`

## Versions
- WSL version : 2.5.10.0
- Docker Engine : 29.4.0
- Docker Compose : v5.1.2
- Distribution WSL : Ubuntu

## Justifications (pour le rapport)
- **WSL2** : Backend natif de Docker Desktop, performances d'I/O optimales.
- **Dossier dans Linux (`/home`)** : Évite l'overhead du système de fichiers NTFS de Windows (performances x10).
- **16 Go alloués** : Conforme aux recommandations du cahier des charges (§6.1).
