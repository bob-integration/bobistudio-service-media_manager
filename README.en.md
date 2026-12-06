# Media Manager — the media manager of Bobi.Studio

*[Version française](README.md)*

The global view of the media library. Service of [bobi.studio](https://github.com/bob-integration/bobistudio), mounted at `services/media_manager/`, opened from Media → Media Manager.

## What it does

The media library lives in the core: each Player, Recorder or Transcoder opens a view of its own media. This service adds the **global** view: every asset of the installation, whichever node it is stored on, in the same library — bins, search, Info sheet.

## Actions

- **Send** an asset to a Player or to Stills.
- **Copy** to another node, with checksum verification.
- **Transcode** to a preset, by a Transcoder on the node.
- **Import** from a network folder granted to the project: the file is copied locally and enters the library.
- **Organise** into bins and sub-bins; deleting a bin leaves the files alone.

## What the service keeps

The library itself lives in the core. The service only keeps what it does not carry: playlists stored on the nodes, available transcoders with their presets, and each user's page layout.

## Requirements

No container: the service runs inside the orchestrator. Copies and imports go through the node agents; network folders come from the Storage service.

## License

GNU GPL v3 or later — see `LICENSE`.
