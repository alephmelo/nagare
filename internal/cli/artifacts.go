package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"

	"github.com/alephmelo/nagare/internal/artifacts"
)

func cmdInputs(c *Client, out io.Writer, runID string) error {
	return printJSONResponse(out, c, runPath(runID)+"/inputs")
}

func cmdArtifacts(c *Client, out io.Writer, args []string) error {
	if len(args) < 1 || len(args) > 2 {
		return fmt.Errorf("usage: nagare artifacts <run_id> [artifact_id]")
	}
	path := runPath(args[0]) + "/artifacts"
	if len(args) == 2 {
		path += "/" + url.PathEscape(args[1])
	}
	return printJSONResponse(out, c, path)
}

func cmdPublishArtifact(c *Client, out io.Writer, runID, filename string) error {
	body, err := readJSONFile(filename, artifacts.MaxRequestBytes)
	if err != nil {
		return err
	}
	data, err := c.Post(runPath(runID)+"/artifacts", body)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, string(data))
	return err
}

func printJSONResponse(out io.Writer, c *Client, path string) error {
	data, err := c.Get(path)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, string(data))
	return err
}

func readJSONFile(path string, limit int64) (json.RawMessage, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit || !json.Valid(data) {
		return nil, fmt.Errorf("file must contain valid JSON of at most %d bytes", limit)
	}
	return data, nil
}
