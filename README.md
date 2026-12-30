# nts-shows-data

Fetch episode details and tracklists for an NTS show using the public NTS API.
The collector uses only the Go standard library.

## :warning: Disclaimer

This is almost entirely written by Copilot, not me,
including the README except this section:

* I've very quickly skimmed the code.
* No promises of maintenance.

## Run locally

Use the show's URL slug (for example, `the-nts-guide-to`):

```sh
go run . -show the-nts-guide-to
```

Or build a binary first:

```sh
go build -o nts-shows-data .
./nts-shows-data -show the-nts-guide-to -output-dir data
```

The output is grouped by show:

```text
data/
└── the-nts-guide-to/
    ├── episodes.json
    └── tracklistings/
        ├── <episode-alias>.csv
        └── ...
```

`episodes.json` contains each episode's broadcast datetime (`datetime`, in ISO
8601 format), NTS page URL, description, genres, first available external media
URL and the relative path to its tracklist CSV. The CSVs contain the tracklist
fields returned by NTS; unavailable values are left blank.

Requests are spaced at least 250 ms apart across tracklist workers. HTTP 429,
500, 502, 503 and 504 responses are retried up to three times with exponential
backoff. `Retry-After` is honored up to one minute; longer waits stop the run
with an error.

## Run with Docker

Build the image and mount a writable output directory:

```sh
docker build -t nts-shows-data .
mkdir -p data
docker run --rm \
  --user "$(id -u):$(id -g)" \
  --volume "$PWD/data:/data" \
  nts-shows-data \
  -show the-nts-guide-to \
  -output-dir /data
```

## Retrieve data with GitHub Actions

Run the **Retrieve NTS show data** workflow from the Actions tab and enter an
NTS show slug. The workflow fetches all episodes and replaces the
`retrieved-data` branch with a force-pushed orphan commit containing only the
generated data for that show. The repository's default branch and source files
are not included in that branch.

The CI workflow runs Go tests, vetting, native and Docker builds, and a zizmor
audit of the GitHub Actions workflows. Dependabot checks GitHub Actions and
Docker image references weekly.

Run the Go tests locally with:

```sh
go test -race ./...
```
