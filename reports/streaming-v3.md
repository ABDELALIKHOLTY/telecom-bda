# Streaming v3 · Migration du 23 décembre 2026

## Périmètre

Le master et le worker utilisent Spark 3.5.5, Scala 2.12, Java 11 et Python 3.10.22. Le connecteur Kafka et ses dépendances sont intégrés dans [l’image Docker](../infrastructure/spark/Dockerfile.35). Éviter d’ajouter le connecteur Spark 3.0 à la soumission. Le profil de calcul ne change ni l’image du serveur Jupyter historique ni le poste local. Pour le notebook de rejeu utiliser le noyau local du projet qui appelle Spark par Docker.

## Fonctionnement des fenêtres

| Règle | Durée | Pas | Seuil |
|---|---:|---:|---|
| Surcharge par cellule | 60 s | 10 s | Plus de 500 appels |
| Échecs par cellule | 5 min | 1 min | Plus de 15 % avec au moins 10 appels |
| Données par zone | 1 h | 5 min | Plus de 1 048 576 Mo |
| Durée excessive | Un événement | Immédiat au traitement du lot | Au moins 10 800 s |

Le [job](../spark-jobs/streaming/job_streaming_alerts.py) calcule les débuts de tous les intervalles contenant un événement, borne finale exclue. L’état est partagé entre les lots même quand l’heure change. Chaque mise à jour publie la fenêtre se terminant au premier pas après le dernier événement de cette fenêtre. Les fenêtres suivantes contenant les mêmes événements ne produisent donc pas simultanément la même alerte. Les mesures sont provisoires, sans attente de la clôture. Les consommateurs doivent tenir compte des mises à jour par `alert_id`.

Le filigrane porte sur le début des intervalles avec un délai de 3 610 s pour couvrir la fenêtre la plus longue et une marge de 10 s. Il ne s’agit pas d’un rejet strict de tous les événements en retard de plus de 10 s. Le nettoyage avance au prochain lot de données. Le référentiel des cellules est créé dans la JVM avec deux colonnes, sans démarrage de workers Python pour cette jointure.

## Exploitation

Construire l’image une fois puis démarrer les deux services de calcul. Prévoir un créneau sans application active pour une bascule depuis Spark 3.0. Vérifier aussi la compatibilité des anciens checkpoints batch avant de reprendre une ingestion existante.

```powershell
docker compose build spark-master
docker compose up -d --no-deps spark-master spark-worker
```

Pour maintenir le flux actif, démarrer le profil avant les producteurs, sur un cluster dont Kafka et HDFS sont déjà prêts. Ne pas lancer simultanément un autre lecteur sur le même checkpoint. Le démarrage par défaut du projet laisse ce profil désactivé.

```powershell
docker compose --profile streaming up -d --no-deps streaming
docker compose logs -f streaming
```

Le premier démarrage v3 lit les nouveaux messages après initialisation de ses offsets (`latest`). Vérifier les messages en attente avant toute bascule. Si une reprise historique est nécessaire, planifier une première exécution avec les offsets explicites voulus et une déduplication en aval. Les redémarrages suivants reprennent le checkpoint v3. La v2 reste intacte et son état ne migre pas automatiquement. Ne pas utiliser ses fichiers d’état avec le nouveau plan.

- Checkpoint HDFS dans `/data/checkpoints/streaming_alerts_v3`.
- Parquet dans `/data/processed/streaming_alerts_v3/batch_id=…`. Après les premières écritures, utiliser le [DDL Hive](../sql/hive/02_create_streaming_table.sql) et rafraîchir les partitions de `network_alerts_v3` avant lecture.
- Le profil permanent réduit les redémarrages. Un flux inactif peut toujours payer le coût du premier lot. Les mesures sur des rafales espacées ne garantissent pas une latence en charge continue.

## Recette isolée

```powershell
python scripts/audit_sprint3.py
# Remplacer ID_AUDIT par la valeur AUDIT du test terminé, une seule fois.
python scripts/check_s3_restart.py ID_AUDIT
```

L’essai final `s3audita683224f11` utilise des topics Kafka et des chemins HDFS isolés. Le chronomètre démarre avant le premier envoi et s’arrête à la réception Kafka des dernières valeurs attendues sur clés distinctes. Les mises à jour intermédiaires dues au découpage en micro-lots restent visibles dans le journal.

| Essai | Durée | Résultat |
|---|---:|---|
| Démarrage complet avec envoi avant spark-submit | 21,077 s | Dépasse 5 s |
| Trois rafales à chaud de 648 CDR | 3,695 s · 3,202 s · 3,136 s | Quatre types détectés sous 5 s |
| Franchissement de l’heure | 2,080 s depuis le second envoi | 510 appels, 40 % d’échecs et 1 092 500 Mo |
| Reprise avec un appel supplémentaire | 11,081 s de traitement interne | Compteur restauré à 511 |

La première moitié du scénario fractionné à 14 h 59 min 45 s ne déclenche aucune alerte. La seconde à 15 h 00 min 15 s déclenche les trois alertes agrégées. Les mesures internes incluent les écritures et excluent le lancement du processus. Les 9,493 s de l’ancien audit étaient internes. Elles ne se comparent pas directement aux 21,077 s de bout en bout.

Les versions intermédiaires ont aussi dépassé le seuil à chaud (5,737 s et 5,077 s). La marge minimale du dernier essai est de 1,305 s. Le test automatique contrôle le délai à chaud et signale le délai à froid séparément. Il reste à valider la stabilité sur plusieurs séries sous charge.

Journaux locaux dans `logs/sprint3/final35.log`, `logs/sprint3/resume35.log` et `logs/sprint3/ml35.log`. Le notebook rejoué sur l’image isolée retrouve les trois matrices de confusion précédentes, sans réentraînement.

## Régression après la migration

- S1 · relecture du lot existant `s1-20261223105640` avec le nouveau Spark. Les 51 000 lignes et neuf champs correspondent entre Kafka et Parquet, y compris les multiplicités. Journal `logs/sprint1/relecture35.log`.
- S2 · `s2_7246d0f66ff5` a ingéré un million de CDR sans rejet. Les 12 tâches des trois DAGs prennent 175,851 s (182,725 s avec le démarrage des commandes). La production initiale des événements et les contrôles finaux sont hors chronométrage. Hive retrouve le million dans les agrégats, cinq semaines de Top 100 et 5 174 scores. Journal `logs/sprint2/migration35.log`.
- S3 · le DDL Hive a été testé dans cette base isolée sur les sorties de l’essai streaming. Les 28 lignes lues incluent les mises à jour et la reprise. Quatre types sont présents jusqu’au lot 8. Journal `logs/sprint3/hive35.log`.
- Suite Python · 96 tests réussis, couverture globale de 89 % sur les modules mesurés et 97 % sur le job streaming. Journal `logs/sprint3/unit35.log`.
