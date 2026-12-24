package webapp

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strings"
	"sync"

	"github.com/evanw/esbuild/pkg/api"
)

// bundle is the web app as browsers get it: minified, with the code every page
// runs in one place and each view's own code in a file only its pages load.
// Every name carries a hash of its content, so a file is cached until it
// changes, whatever else a deploy changes.
type bundle struct {
	files map[string][]byte // served name -> content
	entry map[string]string // source file -> served name
	// imports are the files a served file cannot run without.
	imports map[string][]string
}

// embeddedBundle is the bundle of the embedded sources, built on first use.
var embeddedBundle = sync.OnceValues(func() (*bundle, error) {
	files, err := fs.Sub(staticFS, "static")
	if err != nil {
		return nil, err
	}
	return buildBundle(files)
})

// buildBundle bundles app.js (and what it imports, view by view) and the
// stylesheets from the embedded sources.
func buildBundle(files fs.FS) (*bundle, error) {
	const namespace = "static"
	result := api.Build(api.BuildOptions{
		EntryPoints:       []string{"app.js", "app.css", "mutations.css"},
		Bundle:            true,
		Splitting:         true,
		Format:            api.FormatESModule,
		Target:            api.ES2022,
		MinifyWhitespace:  true,
		MinifyIdentifiers: true,
		MinifySyntax:      true,
		AbsWorkingDir:     "/",
		Outdir:            "/",
		EntryNames:        "[name]-[hash]",
		ChunkNames:        "[name]-[hash]",
		Metafile:          true,
		LogLevel:          api.LogLevelSilent,
		Plugins: []api.Plugin{{Name: "embedded", Setup: func(build api.PluginBuild) {
			build.OnResolve(api.OnResolveOptions{Filter: ".*"}, func(args api.OnResolveArgs) (api.OnResolveResult, error) {
				if args.Kind == api.ResolveCSSURLToken { // a data: picture
					return api.OnResolveResult{Path: args.Path, External: true}, nil
				}
				return api.OnResolveResult{Path: path.Clean(args.Path), Namespace: namespace}, nil
			})
			build.OnLoad(api.OnLoadOptions{Filter: ".*", Namespace: namespace}, func(args api.OnLoadArgs) (api.OnLoadResult, error) {
				data, err := fs.ReadFile(files, args.Path)
				contents, loader := string(data), api.LoaderJS
				if path.Ext(args.Path) == ".css" {
					loader = api.LoaderCSS
				}
				return api.OnLoadResult{Contents: &contents, Loader: loader}, err
			})
		}}},
	})
	if len(result.Errors) > 0 {
		return nil, errors.New("bundle the web app: " + strings.Join(api.FormatMessages(result.Errors, api.FormatMessagesOptions{}), "\n"))
	}
	var meta struct {
		Outputs map[string]struct {
			EntryPoint string
			Imports    []struct{ Path, Kind string }
		}
	}
	if err := json.Unmarshal([]byte(result.Metafile), &meta); err != nil {
		return nil, fmt.Errorf("bundle the web app: %w", err)
	}
	b := &bundle{files: map[string][]byte{}, entry: map[string]string{}, imports: map[string][]string{}}
	for _, file := range result.OutputFiles {
		b.files[path.Base(file.Path)] = file.Contents
	}
	for name, output := range meta.Outputs {
		if source, ok := strings.CutPrefix(output.EntryPoint, namespace+":"); ok {
			b.entry[source] = name
		}
		for _, imported := range output.Imports {
			if imported.Kind == "import-statement" {
				b.imports[name] = append(b.imports[name], imported.Path)
			}
		}
	}
	return b, nil
}

// needs is every file that must arrive before the given source files can run,
// themselves included.
func (b *bundle) needs(sources ...string) ([]string, error) {
	var found []string
	var visit func(name string)
	visit = func(name string) {
		if slices.Contains(found, name) {
			return
		}
		found = append(found, name)
		for _, imported := range b.imports[name] {
			visit(imported)
		}
	}
	for _, source := range sources {
		name, ok := b.entry[source]
		if !ok {
			return nil, fmt.Errorf("the web app bundle has no %s", source)
		}
		visit(name)
	}
	return found, nil
}

// tags is the shell's <head>: the stylesheets, the page's own code in one round
// trip instead of one per import, and the script that starts it.
func (b *bundle) tags(app, view string) (string, error) {
	scripts, err := b.needs(app, view)
	if err != nil {
		return "", err
	}
	styles, err := b.needs("app.css", "mutations.css")
	if err != nil {
		return "", err
	}
	var out strings.Builder
	for _, name := range styles {
		fmt.Fprintf(&out, "<link rel=\"stylesheet\" href=\"%s%s\">\n", AssetPrefix, name)
	}
	for _, name := range scripts {
		fmt.Fprintf(&out, "<link rel=\"modulepreload\" href=\"%s%s\">\n", AssetPrefix, name)
	}
	fmt.Fprintf(&out, "<script type=\"module\" src=\"%s%s\"></script>", AssetPrefix, b.entry[app])
	return out.String(), nil
}
