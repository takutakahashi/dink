// Command generate writes a small Docker-save archive for the image save/load
// E2E. The image is FROM scratch, contains a static probe binary and a unique
// proof file, and needs no registry or builder to construct.
package main

import (
	"archive/tar"
	"bytes"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/layout"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
)

func main() {
	probePath := flag.String("probe", "", "path to the static probe binary")
	outputPath := flag.String("output", "", "path of the Docker-save archive to write")
	tagValue := flag.String("tag", "dink-e2e-image-save:latest", "image tag recorded in the archive")
	proof := flag.String("proof", "", "unique proof text stored at /proof")
	platform := flag.String("platform", "linux/amd64", "GOOS/GOARCH recorded in the image config")
	format := flag.String("format", "docker", "archive format: docker (manifest.json) or oci (image-layout tar)")
	flag.Parse()
	if *probePath == "" || *outputPath == "" || *proof == "" {
		fatalf("-probe, -output and -proof are required")
	}
	probe, err := os.ReadFile(*probePath)
	if err != nil {
		fatalf("read probe: %v", err)
	}
	osName, architecture, ok := strings.Cut(*platform, "/")
	if !ok || osName == "" || architecture == "" {
		fatalf("-platform must be GOOS/GOARCH, got %q", *platform)
	}

	layer, err := buildLayer(probe, []byte(*proof+"\n"))
	if err != nil {
		fatalf("build layer: %v", err)
	}
	image, err := mutate.AppendLayers(empty.Image, layer)
	if err != nil {
		fatalf("append layer: %v", err)
	}
	config, err := image.ConfigFile()
	if err != nil {
		fatalf("read config: %v", err)
	}
	config.Created = v1.Time{Time: time.Unix(0, 0).UTC()}
	config.OS = osName
	config.Architecture = architecture
	config.Config.Entrypoint = []string{"/probe"}
	config.Config.Cmd = []string{"/proof"}
	config.Config.Labels = map[string]string{"dink.e2e.image-save": "1"}
	image, err = mutate.ConfigFile(image, config)
	if err != nil {
		fatalf("write config: %v", err)
	}
	reference, err := name.NewTag(*tagValue)
	if err != nil {
		fatalf("invalid -tag: %v", err)
	}
	switch strings.ToLower(strings.TrimSpace(*format)) {
	case "docker":
		file, err := os.Create(*outputPath)
		if err != nil {
			fatalf("create archive: %v", err)
		}
		if err := tarball.Write(reference, image, file); err != nil {
			_ = file.Close()
			fatalf("write archive: %v", err)
		}
		if err := file.Close(); err != nil {
			fatalf("close archive: %v", err)
		}
	case "oci":
		if err := writeOCILayout(*outputPath, reference.Name(), image); err != nil {
			fatalf("write OCI layout archive: %v", err)
		}
	default:
		fatalf("-format must be docker or oci, got %q", *format)
	}
	configName, err := image.ConfigName()
	if err != nil {
		fatalf("read config digest: %v", err)
	}
	manifest, err := image.Digest()
	if err != nil {
		fatalf("read manifest digest: %v", err)
	}
	fmt.Printf("source_tag=%s\n", reference.Name())
	fmt.Printf("image_id=sha256:%s\n", configName.Hex)
	fmt.Printf("manifest_digest=%s\n", manifest.String())
}

func buildLayer(probe, proof []byte) (v1.Layer, error) {
	var buffer bytes.Buffer
	writer := tar.NewWriter(&buffer)
	header := func(name string, mode int64, size int) *tar.Header {
		return &tar.Header{
			Name: name, Mode: mode, Size: int64(size), Typeflag: tar.TypeReg,
			ModTime: time.Unix(0, 0).UTC(), Uid: 0, Gid: 0,
		}
	}
	if err := writer.WriteHeader(header("probe", 0o755, len(probe))); err != nil {
		return nil, err
	}
	if _, err := writer.Write(probe); err != nil {
		return nil, err
	}
	if err := writer.WriteHeader(header("proof", 0o644, len(proof))); err != nil {
		return nil, err
	}
	if _, err := writer.Write(proof); err != nil {
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return tarball.LayerFromReader(bytes.NewReader(buffer.Bytes()))
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}

// writeOCILayout writes a genuine OCI image-layout tar (oci-layout, index.json
// and blobs/) with the requested tag in the descriptor's ref.name annotation.
// It deliberately contains no manifest.json, exercising the OCI path of
// /images/load.
func writeOCILayout(outputPath, reference string, image v1.Image) error {
	directory, err := os.MkdirTemp("", "dink-e2e-oci-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(directory)
	index, err := layout.Write(directory, empty.Index)
	if err != nil {
		return err
	}
	if err := index.AppendImage(image, layout.WithAnnotations(map[string]string{
		"org.opencontainers.image.ref.name": reference,
	})); err != nil {
		return err
	}
	file, err := os.Create(outputPath)
	if err != nil {
		return err
	}
	writer := tar.NewWriter(file)
	walkErr := filepath.Walk(directory, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(directory, path)
		if err != nil {
			return err
		}
		if relative == "." {
			return nil
		}
		relative = filepath.ToSlash(relative)
		modified := time.Unix(0, 0).UTC()
		if info.IsDir() {
			return writer.WriteHeader(&tar.Header{Name: relative, Typeflag: tar.TypeDir, Mode: 0o755, ModTime: modified})
		}
		if err := writer.WriteHeader(&tar.Header{Name: relative, Typeflag: tar.TypeReg, Mode: 0o644, Size: info.Size(), ModTime: modified}); err != nil {
			return err
		}
		source, err := os.Open(path)
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(writer, source)
		closeErr := source.Close()
		if copyErr != nil {
			return copyErr
		}
		return closeErr
	})
	if walkErr != nil {
		_ = writer.Close()
		_ = file.Close()
		return walkErr
	}
	if err := writer.Close(); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}
