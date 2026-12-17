package standtest

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// realmFile is the stand's realm, from this package's directory. Keycloak
// imports it when the stand starts and fills its ${NAME} placeholders from
// the environment.
const realmFile = "../../deploy/compose/keycloak/pocketbook-realm.json"

// placeholder is a whole value that names a variable and nothing else.
var placeholder = regexp.MustCompile(`^\$\{([A-Z][A-Z0-9_]*)\}$`)

// realmExport is what the tests read of the realm file.
type realmExport struct {
	Roles struct {
		Realm []struct {
			Name string `json:"name"`
		} `json:"realm"`
	} `json:"roles"`
	Users         []realmUser `json:"users"`
	Organizations []struct {
		Alias   string      `json:"alias"`
		Members []realmUser `json:"members"`
	} `json:"organizations"`
	Clients []realmClient `json:"clients"`
	Flows   []realmFlow   `json:"authenticationFlows"`
	Configs []realmConfig `json:"authenticatorConfig"`
}

type realmUser struct {
	Username   string   `json:"username"`
	Email      string   `json:"email"`
	RealmRoles []string `json:"realmRoles"`
	Groups     []string `json:"groups"`
}

type realmClient struct {
	ClientID                  string            `json:"clientId"`
	PublicClient              bool              `json:"publicClient"`
	Secret                    string            `json:"secret"`
	StandardFlowEnabled       bool              `json:"standardFlowEnabled"`
	ImplicitFlowEnabled       bool              `json:"implicitFlowEnabled"`
	DirectAccessGrantsEnabled bool              `json:"directAccessGrantsEnabled"`
	ServiceAccountsEnabled    bool              `json:"serviceAccountsEnabled"`
	RedirectURIs              []string          `json:"redirectUris"`
	WebOrigins                []string          `json:"webOrigins"`
	DefaultClientScopes       []string          `json:"defaultClientScopes"`
	Attributes                map[string]string `json:"attributes"`
	FlowOverrides             map[string]string `json:"authenticationFlowBindingOverrides"`
	ProtocolMappers           []struct {
		Config map[string]string `json:"config"`
	} `json:"protocolMappers"`
}

type realmFlow struct {
	ID         string `json:"id"`
	Alias      string `json:"alias"`
	Executions []struct {
		Authenticator string `json:"authenticator"`
		Config        string `json:"authenticatorConfig"`
		FlowAlias     string `json:"flowAlias"`
		Requirement   string `json:"requirement"`
	} `json:"authenticationExecutions"`
}

// realmConfig is an authenticator's configuration.
type realmConfig struct {
	Alias  string            `json:"alias"`
	Config map[string]string `json:"config"`
}

func readRealm(t *testing.T) realmExport {
	t.Helper()
	var realm realmExport
	if err := json.Unmarshal([]byte(readFile(t, realmFile)), &realm); err != nil {
		t.Fatal(err)
	}
	return realm
}

// flow returns the first flow match accepts.
func (r realmExport) flow(t *testing.T, match func(realmFlow) bool) realmFlow {
	t.Helper()
	i := slices.IndexFunc(r.Flows, match)
	if i < 0 {
		t.Fatal("the realm lacks a flow")
	}
	return r.Flows[i]
}

// steps lists the flow a client binds to binding, each step as its
// authenticator or subflow and its requirement.
func (r realmExport) steps(t *testing.T, clientID, binding string) []string {
	t.Helper()
	i := slices.IndexFunc(r.Clients, func(c realmClient) bool { return c.ClientID == clientID })
	if i < 0 {
		t.Fatalf("the realm has no client %s", clientID)
	}
	id := r.Clients[i].FlowOverrides[binding]
	var steps []string
	for _, e := range r.flow(t, func(f realmFlow) bool { return f.ID != "" && f.ID == id }).Executions {
		steps = append(steps, e.Authenticator+e.FlowAlias+" "+e.Requirement)
	}
	return steps
}

// realmSecrets collects the variables a realm's placeholders name and the
// secrets it writes out.
type realmSecrets struct {
	named    []string
	problems []error
}

func (w *realmSecrets) add(format string, args ...any) {
	w.problems = append(w.problems, fmt.Errorf(format, args...))
}

// walk visits a realm's JSON node at path; inCredential says it lies within
// a user's credentials.
func (w *realmSecrets) walk(path string, node any, inCredential bool) {
	switch node := node.(type) {
	case map[string]any:
		w.walkObject(path, node, inCredential)
	case []any:
		for i, value := range node {
			w.walk(fmt.Sprintf("%s[%d]", path, i), value, inCredential)
		}
	case string:
		if match := placeholder.FindStringSubmatch(node); match != nil {
			w.named = append(w.named, match[1])
		} else if strings.Contains(node, "${") {
			w.add("%s is %q, want a placeholder to be the whole value", path, node)
		}
	}
}

func (w *realmSecrets) walkObject(path string, node map[string]any, inCredential bool) {
	for key, value := range node {
		at := path + "." + key
		switch {
		case key == "credentials":
			w.walk(at, value, true)
			continue
		case inCredential && (key == "secretData" || key == "credentialData" || key == "hashedSaltedValue"):
			w.add("%s: a credential is written as a hash, want its value as a placeholder", at)
		case key == "secret" || (inCredential && key == "value"):
			text, isText := value.(string)
			if match := placeholder.FindStringSubmatch(text); !isText || match == nil {
				w.add("%s is %v, want a placeholder ${NAME}: a secret of the stand lives in .env", at, value)
			}
		}
		w.walk(at, value, inCredential)
	}
}

// checkRealmSecrets returns every realm file rule broken, or nil: a client
// secret and a user password are placeholders and never values, a
// credential is never written as a hash, and every variable a placeholder
// names has a value in .env.example and reaches Keycloak through
// compose.yaml.
func checkRealmSecrets(realm, compose, env string) error {
	var root any
	if err := json.Unmarshal([]byte(realm), &root); err != nil {
		return fmt.Errorf("the realm is not JSON: %w", err)
	}
	w := &realmSecrets{}
	w.walk("", root, false)

	values := parseEnvExample(env)
	_, keycloak, _ := strings.Cut(compose, "\n  keycloak:\n")
	keycloak, _, _ = strings.Cut(keycloak, "\n\n")
	slices.Sort(w.named)
	for _, name := range slices.Compact(w.named) {
		if values[name] == "" {
			w.add("the realm names %s, which .env.example does not set", name)
		}
		if !strings.Contains(keycloak, "\n      "+name+": ${"+name+":?}\n") {
			w.add("the realm names %s, which the service keycloak of compose.yaml does not get as %s: ${%s:?}", name, name, name)
		}
	}
	if len(w.named) == 0 {
		w.add("the realm names no variable: its users have no password and its clients no secret")
	}
	return errors.Join(w.problems...)
}

// The stand's realm holds no password and no secret, only placeholders, and
// every variable they name is in .env.example and reaches Keycloak. Each row
// breaks one rule in a copy of the real files.
func TestStand_realmHoldsNoSecret(t *testing.T) {
	realm, compose, env := readFile(t, realmFile), readCompose(t), readFile(t, envExampleFile)
	if err := checkRealmSecrets(realm, compose, env); err != nil {
		t.Fatalf("the realm of the stand breaks its rules:\n%v", err)
	}
	// Keycloak reads the file where compose.yaml mounts it, and only with
	// --import-realm.
	for _, line := range []string{
		`    command: ["start-dev", "--import-realm"]`,
		"      - ./keycloak/pocketbook-realm.json:/opt/keycloak/data/import/pocketbook-realm.json:ro",
	} {
		if !strings.Contains(compose, line+"\n") {
			t.Errorf("%s has no line %q: Keycloak does not import the realm", composeFile, strings.TrimSpace(line))
		}
	}

	const (
		password = `"value": "${KEYCLOAK_TEST_USER_PASSWORD}"`
		secret   = `"secret": "${KEYCLOAK_LOAD_CLIENT_SECRET}"`
	)
	tests := []struct {
		name string
		file string // realm, compose or env
		old  string
		new  string
		want string
	}{
		{name: "a password written out", file: "realm", old: password, new: `"value": "pocketbook"`, want: "want a placeholder ${NAME}"},
		{name: "a secret written out", file: "realm", old: secret, new: `"secret": "pocketbook-load-secret"`, want: "want a placeholder ${NAME}"},
		{name: "a placeholder inside a value", file: "realm", old: secret, new: `"secret": "x-${KEYCLOAK_LOAD_CLIENT_SECRET}"`, want: "want a placeholder ${NAME}"},
		{name: "a password written as a hash", file: "realm", old: password, new: password + `, "secretData": "{}"`, want: "a credential is written as a hash"},
		{name: "a variable missing from .env.example", file: "env", old: "KEYCLOAK_LOAD_CLIENT_SECRET=pocketbook-load-secret\n", new: "", want: "the realm names KEYCLOAK_LOAD_CLIENT_SECRET, which .env.example does not set"},
		{name: "a variable that does not reach Keycloak", file: "compose", old: "      KEYCLOAK_TEST_USER_PASSWORD: ${KEYCLOAK_TEST_USER_PASSWORD:?}\n", new: "", want: "the realm names KEYCLOAK_TEST_USER_PASSWORD, which the service keycloak of compose.yaml does not get"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			files := map[string]*string{"realm": &realm, "compose": &compose, "env": &env}
			original := *files[tt.file]
			if !strings.Contains(original, tt.old) {
				t.Fatalf("the %s file has no %q: the row no longer breaks what it says", tt.file, tt.old)
			}
			// Every realm user has the password: the row breaks the first.
			*files[tt.file] = strings.Replace(original, tt.old, tt.new, 1)
			defer func() { *files[tt.file] = original }()

			err := checkRealmSecrets(realm, compose, env)
			if err == nil {
				t.Fatal("checkRealmSecrets = nil, want the broken rule")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("checkRealmSecrets = %q, want it to say %q", err, tt.want)
			}
		})
	}
}

// The stand's root has the role root alone, no group, no organization and
// no email, so its token names no brand. The direct grants of pocketbook-dev
// and pocketbook-bff-signin deny it before the password; the staff's browser
// flow lets it through to a code with PKCE.
func TestStand_realmRoot(t *testing.T) {
	realm := readRealm(t)
	checkRootUser(t, realm)

	want := []string{"direct-grant-validate-username REQUIRED", "deny players CONDITIONAL", "deny root CONDITIONAL", "direct-grant-validate-password REQUIRED"}
	if got := realm.steps(t, "pocketbook-dev", "direct_grant"); !slices.Equal(got, want) {
		t.Errorf("the direct grant of pocketbook-dev is %v, want %v: root is denied before its password", got, want)
	}
	want = []string{"direct-grant-validate-username REQUIRED", "deny root CONDITIONAL", "direct-grant-validate-password REQUIRED"}
	if got := realm.steps(t, "pocketbook-bff-signin", "direct_grant"); !slices.Equal(got, want) {
		t.Errorf("the direct grant of pocketbook-bff-signin is %v, want %v: root is denied before its password", got, want)
	}
	if got := realm.steps(t, "pocketbook-bff-staff", "browser"); slices.Contains(got, "deny root CONDITIONAL") {
		t.Errorf("the browser flow of the staff is %v: it denies root, which signs in there", got)
	}
	checkDenyRoot(t, realm)
}

// checkRootUser wants the role root, and the user root with it alone, in no
// group or organization and without an email.
func checkRootUser(t *testing.T, realm realmExport) {
	t.Helper()
	var roles []string
	for _, role := range realm.Roles.Realm {
		roles = append(roles, role.Name)
	}
	if !slices.Contains(roles, "root") {
		t.Errorf("the realm has the roles %v, want root among them", roles)
	}
	user := slices.IndexFunc(realm.Users, func(u realmUser) bool { return u.Username == "root" })
	if user < 0 {
		t.Fatal("the realm has no user root")
	}
	if root := realm.Users[user]; !slices.Equal(root.RealmRoles, []string{"root"}) || len(root.Groups) != 0 || root.Email != "" {
		t.Errorf("root has the roles %v, the groups %v and the email %q; want the role root alone, no group and no email", root.RealmRoles, root.Groups, root.Email)
	}
	for _, organization := range realm.Organizations {
		if slices.ContainsFunc(organization.Members, func(u realmUser) bool { return u.Username == "root" }) {
			t.Errorf("root is a member of %s, want no organization: its token would name a brand", organization.Alias)
		}
	}
}

// checkDenyRoot wants the subflow deny root to deny the users whose role is
// root.
func checkDenyRoot(t *testing.T, realm realmExport) {
	t.Helper()
	deny := realm.flow(t, func(f realmFlow) bool { return f.Alias == "deny root" })
	var steps []string
	for _, e := range deny.Executions {
		steps = append(steps, e.Authenticator+" "+e.Requirement)
	}
	if want := []string{"conditional-user-role REQUIRED", "deny-access-authenticator REQUIRED"}; !slices.Equal(steps, want) {
		t.Fatalf("deny root is %v, want %v", steps, want)
	}
	config := slices.IndexFunc(realm.Configs, func(c realmConfig) bool { return c.Alias == deny.Executions[0].Config })
	if config < 0 || realm.Configs[config].Config["condUserRole"] != "root" || realm.Configs[config].Config["negate"] != "false" {
		t.Errorf("the condition of deny root, %q, is not the role root", deny.Executions[0].Config)
	}
}

// The staff's client in the stand's realm takes a code with PKCE S256 and
// nothing else, has a secret, sends the code to the back-office callback
// only, gives tokens BFF takes, with the staff's lifetimes in pocketbook-dev,
// and its browser flow denies a player before the password.
func TestStand_realmStaffClient(t *testing.T) {
	realm := readRealm(t)
	i := slices.IndexFunc(realm.Clients, func(c realmClient) bool { return c.ClientID == "pocketbook-bff-staff" })
	if i < 0 {
		t.Fatal("the realm has no client pocketbook-bff-staff")
	}
	staff := realm.Clients[i]
	if staff.PublicClient || staff.Secret != "${KEYCLOAK_BFF_STAFF_CLIENT_SECRET}" {
		t.Errorf("the client of the staff is public %t with the secret %q, want a confidential client with its placeholder", staff.PublicClient, staff.Secret)
	}
	if !staff.StandardFlowEnabled || staff.ImplicitFlowEnabled || staff.DirectAccessGrantsEnabled || staff.ServiceAccountsEnabled {
		t.Errorf("the flows of the client of the staff: standard %t, implicit %t, password %t, service account %t; want the standard flow alone",
			staff.StandardFlowEnabled, staff.ImplicitFlowEnabled, staff.DirectAccessGrantsEnabled, staff.ServiceAccountsEnabled)
	}
	if !slices.Equal(staff.RedirectURIs, []string{"http://bo.localhost:8000/api/staff/callback"}) || len(staff.WebOrigins) != 0 {
		t.Errorf("the client of the staff sends codes to %v and takes the origins %v, want the callback of the back-office alone and no origin", staff.RedirectURIs, staff.WebOrigins)
	}
	for name, want := range map[string]string{"pkce.code.challenge.method": "S256", "client.session.idle.timeout": "1800", "client.session.max.lifespan": "36000"} {
		if staff.Attributes[name] != want {
			t.Errorf("the attribute %s of the client of the staff is %q, want %q", name, staff.Attributes[name], want)
		}
	}
	if !slices.Equal(staff.DefaultClientScopes, []string{"basic", "roles", "organization"}) {
		t.Errorf("the scopes of the client of the staff are %v, want basic, roles and organization: the sub, the roles and the brand BFF reads", staff.DefaultClientScopes)
	}
	if len(staff.ProtocolMappers) != 1 || staff.ProtocolMappers[0].Config["included.client.audience"] != "pocketbook-bff" {
		t.Errorf("the client of the staff maps %v, want the audience pocketbook-bff, which BFF takes", staff.ProtocolMappers)
	}
	flow := slices.IndexFunc(realm.Flows, func(f realmFlow) bool { return f.ID != "" && f.ID == staff.FlowOverrides["browser"] })
	if flow < 0 {
		t.Fatalf("the browser flow of the client of the staff, %q, is not a flow of the realm", staff.FlowOverrides["browser"])
	}
	var steps []string
	for _, e := range realm.Flows[flow].Executions {
		steps = append(steps, e.Authenticator+e.FlowAlias+" "+e.Requirement)
	}
	want := []string{"auth-username-form REQUIRED", "deny players CONDITIONAL", "auth-password-form REQUIRED"}
	if !slices.Equal(steps, want) {
		t.Errorf("the browser flow of the client of the staff is %v, want %v: a player is denied before its password", steps, want)
	}
}
