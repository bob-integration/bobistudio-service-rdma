# RDMA — la réplication de flux entre nœuds de Bobi.Studio

*[English version](README.en.md)*

Recopie un flux MXL d'un nœud vers un autre, par RDMA. Service de [bobi.studio](https://github.com/bob-integration/bobistudio), monté sur `services/rdma/`, réglé dans Réglages → RDMA.

## Ce que ça fait

Le bus MXL est local à un nœud. Quand la page Câbles relie une source d'un nœud à un traitement d'un autre, le service pose un **lien de réplication** : le flux est recopié grain par grain dans le domaine MXL du nœud de destination, sous le même identifiant. Le consommateur n'y voit aucune différence avec un flux local.

La copie passe par `libmxl-fabrics` (libfabric) : RoCEv2 ou InfiniBand sur du matériel RDMA, TCP en repli logiciel.

## Deux transports

- **Conteneurs** (défaut) : deux conteneurs par lien, un émetteur et un récepteur.
- **Démon** : un processus `bobi-rdmad` par interface RDMA et par nœud, qui porte tous les liens. Les opérations de connexion passent par une file cadencée : certaines cartes supportent mal les rafales de connexions et de déconnexions.

## Audio en paquets

En mode démon, les flux audio d'une même paire de nœuds peuvent voyager dans quelques flux larges de 32 à 256 canaux. Le nœud de destination les redécoupe en flux d'origine. Le coût de la réplication est par flux, pas par canal : un paquet de 32 canaux coûte ce que coûte un flux de 8.

## Répartition et plafond

Un nœud peut avoir plusieurs interfaces RDMA. Chaque lien prend le chemin le moins chargé, sous un plafond de 85 % du débit (réglable). Si aucun chemin ne tient, le lien est refusé, avec les chiffres.

## Supervision

Débit RDMA par nœud, erreurs des ports avec alerte au-delà d'un seuil, état de chaque lien. Une interface RDMA qui partage sa carte avec une interface ST 2110 est signalée : sans qualité de service sur le commutateur, le RDMA y perd des paquets.

## Prérequis

- Une interface de rôle `rdma` sur chaque nœud concerné ; le service y installe la pile RDMA.
- L'image `bobi-compute`, qui porte `libmxl-fabrics` et le démon `bobi-rdmad`. Ses sources sont dans le dépôt du cœur (`plugins/_compute_runtime/rdmad/`).
- Les règles de transport qui font foi : `docs/reference/RDMA.md` dans le dépôt du cœur.

## Licence

GNU GPL v3 ou ultérieure — voir `LICENSE`.
