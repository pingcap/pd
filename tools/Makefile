# Copyright 2023 TiKV Project Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

ROOT_PATH := $(shell pwd)/..
GO_TOOLS_BIN_PATH := $(ROOT_PATH)/.tools/bin
PATH := $(GO_TOOLS_BIN_PATH):$(PATH)
SHELL := env PATH='$(PATH)' GOBIN='$(GO_TOOLS_BIN_PATH)' $(shell which bash)
# Resolve auto toolchain once so recursive go commands don't mix tool versions in CI.
GO_EFFECTIVE_TOOLCHAIN := $(shell GOTOOLCHAIN=auto go env GOVERSION)

install-tools:
	cd $(ROOT_PATH) && $(MAKE) install-tools

static: install-tools
	@ echo "gofmt ..."
	@ gofmt -s -l -d . 2>&1 | awk '{ print } END { if (NR > 0) { exit 1 } }'
	@ echo "golangci-lint ..."
	@ GOTOOLCHAIN=$(GO_EFFECTIVE_TOOLCHAIN) golangci-lint run -c $(ROOT_PATH)/.golangci.yml --verbose ./... --allow-parallel-runners
	@ echo "modernize ..."
	@ GOTOOLCHAIN=$(GO_EFFECTIVE_TOOLCHAIN) go run golang.org/x/tools/go/analysis/passes/modernize/cmd/modernize@v0.52.0 -test ./...

tidy:
	@ GOTOOLCHAIN=$(GO_EFFECTIVE_TOOLCHAIN) go mod tidy
	git diff go.mod go.sum | cat
	git diff --quiet go.mod go.sum

test: failpoint-enable
	CGO_ENABLED=1 GOTOOLCHAIN=$(GO_EFFECTIVE_TOOLCHAIN) go test ./... -v -tags deadlock -race -cover || { $(MAKE) failpoint-disable && exit 1; }
	$(MAKE) failpoint-disable

# gotest runs a targeted go test with automatic failpoint cleanup. Preserve regex anchors in GOTEST_ARGS.
# Usage: make gotest GOTEST_ARGS='./... -run TestFoo -count=1'
GOTEST_ARGS ?= ./...
.PHONY: gotest
gotest:
	$(MAKE) -C .. install-test-tools
	GOTOOLCHAIN=$(GO_EFFECTIVE_TOOLCHAIN) "$(CURDIR)/../scripts/gotest.sh" $(value GOTEST_ARGS)

ci-test-job:
	if [ -f covprofile ]; then rm covprofile; fi
	CGO_ENABLED=1 GOTOOLCHAIN=$(GO_EFFECTIVE_TOOLCHAIN) go test ./... -tags deadlock -race -cover -covermode=atomic -coverprofile=covprofile -coverpkg=../...

failpoint-enable:
	cd $(ROOT_PATH) && $(MAKE) failpoint-enable

failpoint-disable:
	cd $(ROOT_PATH) && $(MAKE) failpoint-disable
