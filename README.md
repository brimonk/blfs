# blfs

My `git lfs` server.

## Building

```
make
```

## Usage

Either install the systemd service file (and update it for your machine), or

```sh
./blfs database.db
```

Then, in your git repo, configure the lfs like so, if applicable.

```sh
git config lfs.url http://localhost:6000/USERNAME/REPO
```

Then just track and push your large files as you would any other git server installation.

## TODO

1. compression on asset ingest
