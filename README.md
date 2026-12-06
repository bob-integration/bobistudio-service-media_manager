# Media Manager — le gestionnaire de médias de Bobi.Studio

*[English version](README.en.md)*

La vue globale de la base des médias. Service de [bobi.studio](https://github.com/bob-integration/bobistudio), monté sur `services/media_manager/`, ouvert dans Médias → Gestionnaire de médias.

## Ce que ça fait

La base des médias est dans le cœur : chaque Player, Recorder ou Transcoder en ouvre une vue sur ses propres médias. Ce service ajoute la vue **globale** : tous les médias de l'installation, quel que soit le nœud où ils sont rangés, dans la même bibliothèque — bacs, recherche, fiche Infos.

## Les gestes

- **Envoyer** un média vers un Player ou vers les Images fixes.
- **Copier** vers un autre nœud, avec vérification d'empreinte.
- **Transcoder** vers un préréglage, par un Transcoder du nœud.
- **Importer** depuis un dossier réseau accordé au projet : le fichier est copié en local et entre dans la base.
- **Ranger** dans des bacs et des sous-bacs ; un bac se supprime sans toucher aux fichiers.

## Ce que le service garde

La base elle-même vit dans le cœur. Le service ne garde que ce qu'elle ne porte pas : les playlists rangées sur les nœuds, les transcoders disponibles avec leurs préréglages, et la disposition de la page de chaque utilisateur.

## Prérequis

Aucun conteneur : le service tourne dans l'orchestrateur. Les copies et les imports passent par l'agent des nœuds ; les dossiers réseau viennent du service Storage.

## Licence

GNU GPL v3 ou ultérieure — voir `LICENSE`.
