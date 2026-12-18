# petasos
(pronounced "pet-uh-sos")

[![Build Status](https://github.com/rdkcentral/petasos/actions/workflows/ci.yml/badge.svg)](https://github.com/rdkcentral/petasos/actions/workflows/ci.yml)
[![Apache V2 License](http://img.shields.io/badge/license-Apache%20V2-blue.svg)](https://github.com/rdkcentral/petasos/blob/main/LICENSE)
[![GitHub Release](https://img.shields.io/github/release/rdkcentral/petasos.svg)](https://github.com/rdkcentral/petasos/releases)

> [!NOTE]
> This repository moved from [xmidt-org/petasos](https://github.com/xmidt-org/petasos).
> The Go module path is now `github.com/rdkcentral/petasos`. To migrate, change
> imports of `github.com/xmidt-org/petasos` to `github.com/rdkcentral/petasos`.

## Summary
Petasos is the HTTP redirector component of [XMiDT](https://xmidt.io/).
Petasos will redirect http requests to a [talaria](https://github.com/rdkcentral/talaria)
depending on the the device id and talaria service discovery configuration.

## Table of Contents

- [Code of Conduct](#code-of-conduct)
- [Details](#details)
- [Build](#build)
- [Deploy](#deploy)
- [Contributing](#contributing)

## Code of Conduct

This project and everyone participating in it are governed by the [XMiDT Code Of Conduct](https://xmidt.io/code_of_conduct/). 
By participating, you agree to this Code.

## Details
Petasos has one function: to redirect incoming requests to the correct talaria.
The two types of requests are from a device looking to connect to talaria and from scytale looking to forward a request to a device.
In either case, petasos returns an http 307 redirect to the talaria.
Petasos determines the correct talaria via service discovery configuration.
Currently, petasos can be configured either to dynamically coordinate talarias via Consul (`consul` option)
or be statically configured (`fixed` option). Refer to [cluster configuration](https://xmidt.io/docs/operating/getting_started/)
for more information.

Any URI paths (e.g. `/api/v2/device`, `/api/v2/device/send`) will be redirected
to the talaria; petasos doesn't parse or validate the path in the request.
In order for petasos to complete the request, the `X-Webpa-Device-Name` header must
be included.

For example, a docker container running with a fixed configuration will produce the following:
```
$ curl -i  -H "X-Webpa-Device-Name:mac:112233445566" localhost:6400/
HTTP/1.1 307 Temporary Redirect
Content-Type: text/html; charset=utf-8
Location: http://talaria:6200
X-Petasos-Build: 0.1.4
X-Petasos-Flavor: mint
X-Petasos-Region: east
X-Petasos-Server: petasos
X-Petasos-Start-Time: 03 Sep 19 15:39 UTC
Date: Tue, 03 Sep 2019 15:40:04 GMT
Content-Length: 55

<a href="http://talaria:6200">Temporary Redirect</a>.
```

## Configuration

Petasos reads a YAML configuration file, `petasos.yaml`. It uses the file given
with `-f`, or else the first one found in `/etc/petasos`, `$HOME/.petasos` or
the current directory. See [petasos.yaml](petasos.yaml) for every option.

Server, discovery, metrics and tracing configuration honor `PETASOS_`-prefixed
environment overrides for keys present in YAML or registered as Viper defaults,
with dots replaced by underscores. For example, `PETASOS_SERVERS_PRIMARY_ADDRESS`
overrides `servers.primary.address` when that key is configured. Environment
variables alone do not introduce otherwise unknown keys.

Logging retains its previous section-decoding behavior: `PETASOS_LOGGING_LEVEL`
does not override the decoded logging level. Configure logging in YAML instead,
or use `--debug` to override the level.

Flags:
- `-f`, `--file`: the configuration file to use
- `-d`, `--debug`: enable debug logging
- `-v`, `--version`: print the version and exit

The configuration sections are `servers` (primary, health, metrics and pprof),
`prometheus`, `logging`, `service` (service discovery) and `tracing`.

When a server address is omitted, the legacy defaults are `:8080` (primary),
`:8081` (health), `:8082` (metrics) and `:6060` (pprof). An explicitly empty
address disables health, metrics or pprof; an empty primary address prevents
startup. Server timeout defaults retain the previous behavior: primary and
pprof use a 5-second read timeout, and all servers use 30-minute write and
15-second idle timeouts.

The primary server retains the legacy HTTP metrics schema, including
`api_requests_total` (`code` and lowercase `method` labels),
`request_duration_seconds`, `request_size_bytes`, `response_size_bytes`,
`time_writing_header_seconds`, and `in_flight_requests`. Connection metrics
and `maximum_processors` are also exposed with their legacy names.

`GET /health` returns `200` only when at least one healthy discovery source
provides a usable instance. It returns `503` before discovery supplies instances
or while none are available. Discovery retries continue while the server runs;
a failed source does not make health fail if another source provides instances.

Consul watches with `crossDatacenter: true` periodically refresh the datacenter
list, adding watches for new datacenters and removing sources for departed ones.
Set `service.consul.datacenterWatchInterval` to control this interval (default:
`5m`). A failed refresh retains existing watches and is retried; shutdown cancels
both refresh requests and their backoff.

## Build

### Source

In order to build from the source, you need a working Go environment with
version 1.11 or greater. Find more information on the [Go website](https://golang.org/doc/install).

You can directly use `go get` to put the petasos binary into your `GOPATH`:
```bash
GO111MODULE=on go get github.com/rdkcentral/petasos
```

You can also clone the repository yourself and build using make:

```bash
mkdir -p $GOPATH/src/github.com/rdkcentral
cd $GOPATH/src/github.com/rdkcentral
git clone git@github.com:rdkcentral/petasos.git
cd petasos
make build
```

### Makefile

The Makefile has the following options you may find helpful:
* `make build`: builds the petasos binary
* `make docker`: builds a docker image for petasos, making sure to get all
   dependencies
* `make local-docker`: builds a docker image for petasos with the assumption
   that the dependencies can be found already
* `make test`: runs unit tests with coverage for petasos
* `make clean`: deletes previously-built binaries and object files

### RPM

First have a local clone of the source and go into the root directory of the 
repository.  Then use rpkg to build the rpm:
```bash
rpkg srpm --spec <repo location>/<spec file location in repo>
rpkg -C <repo location>/.config/rpkg.conf sources --outdir <repo location>'
```

### Docker

The docker image can be built either with the Makefile or by running a docker
command.  Either option requires first getting the source code.

See [Makefile](#Makefile) on specifics of how to build the image that way.

For running a command, either you can run `docker build` after getting all
dependencies, or make the command fetch the dependencies.  If you don't want to
get the dependencies, run the following command:
```bash
docker build -t petasos:local -f deploy/Dockerfile .
```
If you want to get the dependencies then build, run the following commands:
```bash
GO111MODULE=on go mod vendor
docker build -t petasos:local -f deploy/Dockerfile.local .
```

For either command, if you want the tag to be a version instead of `local`,
then replace `local` in the `docker build` command.

### Kubernetes

A helm chart can be used to deploy petasos to kubernetes
```
helm install xmidt-petasos deploy/helm/petasos
```

## Deploy

For deploying a XMiDT cluster refer to [getting started](https://xmidt.io/docs/operating/getting_started/).

For running locally, ensure you have the binary [built](#Source).  If it's in
your `GOPATH`, run:
```
petasos
```
If the binary is in your current folder, run:
```
./petasos
```

## Contributing

Refer to [CONTRIBUTING.md](CONTRIBUTING.md).
