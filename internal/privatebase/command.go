package privatebase

import (
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
)

// Command is an editing command of the event payload (ABNT NBR 25608,
// A.3.22.2, Table A.38): its arguments by the name of the parameter, "" for
// one absent, empty or null.
type Command struct {
	Name      string
	Arguments map[string]string
}

// The commands of Table A.38 on the private bases and the applications.
const (
	openBase          = "openBase"
	activateBase      = "activateBase"
	deactivateBase    = "deactivateBase"
	saveBase          = "saveBase"
	closeBase         = "closeBase"
	removeBase        = "removeBase"
	addDocument       = "addDocument"
	addApplication    = "addApplication"
	removeApplication = "removeApplication"
	removeDocument    = "removeDocument"
	startDocument     = "startDocument"
	stopDocument      = "stopDocument"
	pauseDocument     = "pauseDocument"
	resumeDocument    = "resumeDocument"
	saveApplication   = "saveApplication"
	saveDocument      = "saveDocument"
)

// The parameters of Table A.38 the manager reads, by the names of the
// editing channel of the NCL formatter.
const (
	baseIDParameter        = "baseId"
	locationParameter      = "location"
	uriListParameter       = "URIList"
	applicationIDParameter = "applicationId"
	minResourcesParameter  = "minResourceURIList"
	storageParameter       = "NVStorageURIList"
	documentIDParameter    = "documentId"
	interfaceIDParameter   = "interfaceId"
	startTimeParameter     = "startTime"
	valueParameter         = "value"
)

const nullArgument = "null"

// The parameters of each command, in the order of Table A.38: those of the
// first two groups and those of the third the NCL formatter applies.
var parametersOf = map[string][]string{
	openBase:           {baseIDParameter, locationParameter},
	activateBase:       {baseIDParameter},
	deactivateBase:     {baseIDParameter},
	saveBase:           {baseIDParameter, locationParameter},
	closeBase:          {baseIDParameter},
	removeBase:         {baseIDParameter},
	addDocument:        {baseIDParameter, uriListParameter},
	addApplication:     {baseIDParameter, uriListParameter, applicationIDParameter, minResourcesParameter, storageParameter},
	removeApplication:  {baseIDParameter, applicationIDParameter},
	removeDocument:     {baseIDParameter, documentIDParameter},
	startDocument:      {baseIDParameter, documentIDParameter, interfaceIDParameter, startTimeParameter},
	stopDocument:       {baseIDParameter, documentIDParameter},
	pauseDocument:      {baseIDParameter, documentIDParameter},
	resumeDocument:     {baseIDParameter, documentIDParameter},
	saveApplication:    {baseIDParameter, applicationIDParameter, locationParameter},
	saveDocument:       {baseIDParameter, documentIDParameter, locationParameter},
	"addNode":          {baseIDParameter, documentIDParameter, "compositeId", "xmlNode", uriListParameter},
	"removeNode":       {baseIDParameter, documentIDParameter, "compositeId", "nodeId"},
	"addInterface":     {baseIDParameter, documentIDParameter, "nodeId", "xmlInterface"},
	"removeInterface":  {baseIDParameter, documentIDParameter, "nodeId", interfaceIDParameter},
	"addLink":          {baseIDParameter, documentIDParameter, "compositeId", "xmlLink"},
	"removeLink":       {baseIDParameter, documentIDParameter, "compositeId", "linkId"},
	"setPropertyValue": {baseIDParameter, documentIDParameter, "nodeId", "propertyId", valueParameter},
}

// Parse reads a command string: name (argument, ...). An argument is a text
// between quotation marks, an XML element or a plain text; only the plain
// text of a value has commas.
func Parse(text string) (Command, error) {
	name, rest, found := strings.Cut(strings.TrimSpace(text), "(")
	name = strings.TrimSpace(name)
	inside, closed := strings.CutSuffix(rest, ")")
	if !found || !closed {
		return Command{}, errors.New("not of the form command (parameters)")
	}
	parameters, known := parametersOf[name]
	if !known {
		return Command{}, fmt.Errorf("command %q not supported", name)
	}
	command := Command{Name: name, Arguments: map[string]string{}}
	rest = strings.TrimSpace(inside)
	for i := 0; rest != ""; i++ {
		if i == len(parameters) {
			return Command{}, fmt.Errorf("%s: more than %d parameters", name, len(parameters))
		}
		argument, after, err := nextArgument(rest, parameters[i] == valueParameter)
		if err != nil {
			return Command{}, fmt.Errorf("%s: %s: %w", name, parameters[i], err)
		}
		command.Arguments[parameters[i]] = argument
		rest = after
	}
	if command.Arguments[baseIDParameter] == "" {
		return Command{}, fmt.Errorf("%s: no %s", name, baseIDParameter)
	}
	return command, nil
}

// The first argument of the text and what follows its comma; last takes a
// plain text whole.
func nextArgument(text string, last bool) (string, string, error) {
	switch {
	case text[0] == '"':
		argument, after, closed := strings.Cut(text[1:], `"`)
		if !closed {
			return "", "", errors.New("quotation mark not closed")
		}
		rest, err := afterComma(after)
		return argument, rest, err
	case text[0] == '<':
		length, err := elementLength(text)
		if err != nil {
			return "", "", err
		}
		rest, err := afterComma(text[length:])
		return text[:length], rest, err
	case last:
		return text, "", nil
	default:
		argument, rest, _ := strings.Cut(text, ",")
		argument = strings.TrimSpace(argument)
		if argument == nullArgument {
			argument = ""
		}
		return argument, strings.TrimSpace(rest), nil
	}
}

func afterComma(text string) (string, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return "", nil
	}
	rest, isComma := strings.CutPrefix(text, ",")
	if !isComma {
		return "", fmt.Errorf("%q in place of a comma", text[:1])
	}
	return strings.TrimSpace(rest), nil
}

// The length in bytes of the XML element at the start of the text.
func elementLength(text string) (int, error) {
	decoder := xml.NewDecoder(strings.NewReader(text))
	depth := 0
	for {
		token, err := decoder.Token()
		if errors.Is(err, io.EOF) {
			return 0, errors.New("XML element not closed")
		}
		if err != nil {
			return 0, err
		}
		switch token.(type) {
		case xml.StartElement:
			depth++
		case xml.EndElement:
			depth--
			if depth == 0 {
				return int(decoder.InputOffset()), nil
			}
		default:
		}
	}
}

// The URIs of a comma-separated list.
func uriList(text string) []string {
	uris := []string{}
	for _, uri := range strings.Split(text, ",") {
		uri = strings.TrimSpace(uri)
		if uri != "" && !slices.Contains(uris, uri) {
			uris = append(uris, uri)
		}
	}
	return uris
}
