// Protocol fixture for the cross-version handover integration test.
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/integrated-recorder/core/internal/adapterproto"
)

var version = "1.0.0"

func main() {
	reader := bufio.NewReader(os.Stdin)
	for {
		request, err := adapterproto.ReadRequest(reader)
		if err != nil {
			return
		}
		var response adapterproto.Response
		switch request.Method {
		case adapterproto.MethodDescribe:
			d := adapterproto.Descriptor{ID: "runtime-update-fixture", Name: "Handover fixture", Version: version, ProtocolVersion: 1,
				Capabilities:        []string{adapterproto.CapabilityResolve, adapterproto.CapabilityRefresh, adapterproto.CapabilityMetadata},
				InputSchema:         adapterproto.Schema{Fields: []adapterproto.Field{{Key: "source_url", Control: "text", Label: "Source URL", Required: true}}},
				ConfigurationSchema: adapterproto.Schema{Fields: []adapterproto.Field{}}, ResourceTypes: []adapterproto.ResourceType{}, MediaTypes: []string{"hls"}}
			response, _ = adapterproto.Success(request.ID, d)
		case adapterproto.MethodResolve:
			var p adapterproto.ResolveParams
			var input struct {
				SourceURL string `json:"source_url"`
			}
			if json.Unmarshal(request.Params, &p) != nil || json.Unmarshal(p.Input, &input) != nil {
				response = adapterproto.Failure(request.ID, "invalid", "invalid input", nil)
				break
			}
			u, err := url.Parse(input.SourceURL)
			if err != nil || u.Hostname() != "127.0.0.1" {
				response = adapterproto.Failure(request.ID, "invalid", "invalid URL", nil)
				break
			}
			stream := u.Path[len("/source/"):]
			media := makeMedia(u.Scheme+"://"+u.Host, stream, "token-0", "session-"+stream)
			response, _ = adapterproto.Success(request.ID, media)
		case adapterproto.MethodRefresh:
			var p adapterproto.RefreshParams
			if json.Unmarshal(request.Params, &p) != nil || version == "3.0.0" {
				response = adapterproto.Failure(request.ID, "incompatible", "refresh incompatible", nil)
				break
			}
			u, err := url.Parse(p.Current.ManifestURL)
			if err != nil || u.Hostname() != "127.0.0.1" {
				response = adapterproto.Failure(request.ID, "invalid", "invalid URL", nil)
				break
			}
			endpoint := u.Scheme + "://" + u.Host + "/e2e/refresh?stream=" + url.QueryEscape(u.Query().Get("stream")) + "&token=" + url.QueryEscape(u.Query().Get("token"))
			var refreshed struct {
				Token string `json:"token"`
			}
			if err = get(endpoint, &refreshed); err != nil || refreshed.Token == "" {
				response = adapterproto.Failure(request.ID, "refresh_failed", "refresh failed", nil)
				break
			}
			media := makeMedia(u.Scheme+"://"+u.Host, u.Query().Get("stream"), refreshed.Token, p.Current.SessionRef)
			response, _ = adapterproto.Success(request.ID, adapterproto.RefreshResult{Media: media})
		case adapterproto.MethodMetadata:
			var p adapterproto.MetadataParams
			if json.Unmarshal(request.Params, &p) != nil {
				response = adapterproto.Failure(request.ID, "invalid", "invalid metadata", nil)
				break
			}
			u, err := url.Parse(p.Current.ManifestURL)
			var metadata struct {
				Title       *string `json:"title"`
				Description *string `json:"description"`
			}
			if err != nil || u.Hostname() != "127.0.0.1" || get(u.Scheme+"://"+u.Host+"/e2e/metadata?stream="+url.QueryEscape(u.Query().Get("stream")), &metadata) != nil {
				response = adapterproto.Failure(request.ID, "metadata_failed", "metadata failed", nil)
				break
			}
			response, _ = adapterproto.Success(request.ID, adapterproto.MetadataResult{Metadata: adapterproto.StreamMetadata{Title: metadata.Title, Description: metadata.Description}})
		case adapterproto.MethodShutdown:
			response, _ = adapterproto.Success(request.ID, map[string]bool{"stopped": true})
			_ = adapterproto.WriteResponse(os.Stdout, response)
			return
		default:
			response = adapterproto.Failure(request.ID, "unsupported", "unsupported method", nil)
		}
		if adapterproto.WriteResponse(os.Stdout, response) != nil {
			return
		}
	}
}

func makeMedia(origin, stream, token, session string) adapterproto.MediaSource {
	return adapterproto.MediaSource{Type: "hls", ManifestURL: fmt.Sprintf("%s/hls/stream.m3u8?stream=%s&token=%s", origin, url.QueryEscape(stream), url.QueryEscape(token)),
		SessionRef: session, RefreshPolicy: &adapterproto.RefreshPolicy{OnHTTPStatus: []int{http.StatusForbidden}}}
}

func get(endpoint string, target any) error {
	client := http.Client{Timeout: 10 * time.Second}
	response, err := client.Get(endpoint)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("fixture response %d", response.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(response.Body, 65536)).Decode(target)
}
