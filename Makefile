# Paseo relay (Go). Requires Go 1.22 or newer.
#
#   make                     build for this machine into bin/paseo-relay
#   make build-linux-amd64   cross-compile one static binary
#   make release             every platform below into bin/

BIN       := paseo-relay
OUT       := bin
PKG       := .
GOFLAGS   := -trimpath
LDFLAGS   := -s -w
PLATFORMS := linux-amd64 linux-arm64 darwin-amd64 darwin-arm64

.PHONY: all build release test vet fmt clean run help
.PHONY: $(PLATFORMS:%=build-%)

all: build

# Host build, symbols intact so a traceback and a debugger stay useful.
build:
	@mkdir -p $(OUT)
	CGO_ENABLED=0 go build $(GOFLAGS) -o $(OUT)/$(BIN) $(PKG)

# Stripped and statically linked: drop the binary on a box and it runs.
release: $(PLATFORMS:%=build-%)

# Static pattern rule, not `build-%`: a phony target skips implicit rule search,
# so a plain pattern rule would print "Nothing to be done".
$(PLATFORMS:%=build-%): build-%:
	@os=$(word 1,$(subst -, ,$*)); arch=$(word 2,$(subst -, ,$*)); \
	mkdir -p $(OUT); \
	CGO_ENABLED=0 GOOS=$$os GOARCH=$$arch go build $(GOFLAGS) -ldflags '$(LDFLAGS)' \
		-o $(OUT)/$(BIN)-$$os-$$arch $(PKG)

test:
	go test -race ./...

vet:
	go vet ./...

fmt:
	gofmt -l -w .

clean:
	rm -rf $(OUT)

run: build
	./$(OUT)/$(BIN) -addr 127.0.0.1:8787

help:
	@awk 'NR>1 && /^$$/{exit} {sub(/^# ?/, ""); print}' Makefile
