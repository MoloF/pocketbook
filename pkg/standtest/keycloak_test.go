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

// The realm of the stand, from the directory of this package. Keycloak
// imports it when the stand starts and writes the values of the environment
// into its placeholders, ${NAME}.
const realmFile = "../../deploy/compose/keycloak/pocketbook-realm.json"

// placeholder is a whole value that names a variable and nothing else.
var placeholder = regexp.MustCompile(`^\$\{([A-Z][A-Z0-9_]*)\}$`)

// checkRealmSecrets returns every rule of the realm file that is broken, or
// nil: a secret of a client and a password of a user are placeholders and
// never values, a credential is never written as a hash, and every variable
// a placeholder names has a value in .env.example and reaches Keycloak
// through compose.yaml.
func checkRealmSecrets(realm, compose, env string) error {
	var problems []error
	problem := func(format string, args ...any) {
		problems = append(problems, fmt.Errorf(format, args...))
	}

	var root any
	if err := json.Unmarshal([]byte(realm), &root); err != nil {
		return fmt.Errorf("the realm is not JSON: %w", err)
	}
	var named []string
	var walk func(path string, node any, inCredential bool)
	walk = func(path string, node any, inCredential bool) {
		switch node := node.(type) {
		case map[string]any:
			for key, value := range node {
				at := path + "." + key
				switch {
				case key == "credentials":
					walk(at, value, true)
					continue
				case inCredential && (key == "secretData" || key == "credentialData" || key == "hashedSaltedValue"):
					problem("%s: a credential is written as a hash, want its value as a placeholder", at)
				case key == "secret" || (inCredential && key == "value"):
					text, isText := value.(string)
					if match := placeholder.FindStringSubmatch(text); !isText || match == nil {
						problem("%s is %v, want a placeholder ${NAME}: a secret of the stand lives in .env", at, value)
					}
				}
				walk(at, value, inCredential)
			}
		case []any:
			for i, value := range node {
				walk(fmt.Sprintf("%s[%d]", path, i), value, inCredential)
			}
		case string:
			if match := placeholder.FindStringSubmatch(node); match != nil {
				named = append(named, match[1])
			} else if strings.Contains(node, "${") {
				problem("%s is %q, want a placeholder to be the whole value", path, node)
			}
		}
	}
	walk("", root, false)

	values := parseEnvExample(env)
	_, keycloak, _ := strings.Cut(compose, "\n  keycloak:\n")
	keycloak, _, _ = strings.Cut(keycloak, "\n\n")
	slices.Sort(named)
	for _, name := range slices.Compact(named) {
		if values[name] == "" {
			problem("the realm names %s, which .env.example does not set", name)
		}
		if !strings.Contains(keycloak, "\n      "+name+": ${"+name+":?}\n") {
			problem("the realm names %s, which the service keycloak of compose.yaml does not get as %s: ${%s:?}", name, name, name)
		}
	}
	if len(named) == 0 {
		problem("the realm names no variable: its users have no password and its clients no secret")
	}
	return errors.Join(problems...)
}

// RM-0007: the realm of the stand holds no password and no secret, only
// placeholders, and every variable they name is in .env.example and reaches
// Keycloak. Each row breaks one rule in a copy of the real files.
func TestTheRealmHoldsNoSecret(t *testing.T) {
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
			// Every user of the realm has the password: the row breaks the
			// first one.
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

// realmUser is what the tests read of a realm user.
type realmUser struct {
	Username   string   `json:"username"`
	Email      string   `json:"email"`
	RealmRoles []string `json:"realmRoles"`
	Groups     []string `json:"groups"`
}

// realmConfig is a realm authenticator's configuration.
type realmConfig struct {
	Alias  string            `json:"alias"`
	Config map[string]string `json:"config"`
}

// Root of the stand (DEC-100193): the role root alone, no group, no
// organization and no email, so its token names no brand. The direct grants
// of pocketbook-dev and pocketbook-bff-signin deny it before the password;
// the browser flow of the staff lets it through to a code with PKCE.
func TestTheRootOfTheRealm(t *testing.T) {
	var realm struct {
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
	if err := json.Unmarshal([]byte(readFile(t, realmFile)), &realm); err != nil {
		t.Fatal(err)
	}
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

	flowOf := func(match func(realmFlow) bool) realmFlow {
		t.Helper()
		i := slices.IndexFunc(realm.Flows, match)
		if i < 0 {
			t.Fatal("the realm lacks a flow")
		}
		return realm.Flows[i]
	}
	stepsOf := func(clientID, binding string) []string {
		t.Helper()
		i := slices.IndexFunc(realm.Clients, func(c realmClient) bool { return c.ClientID == clientID })
		if i < 0 {
			t.Fatalf("the realm has no client %s", clientID)
		}
		id := realm.Clients[i].FlowOverrides[binding]
		var steps []string
		for _, e := range flowOf(func(f realmFlow) bool { return f.ID != "" && f.ID == id }).Executions {
			steps = append(steps, e.Authenticator+e.FlowAlias+" "+e.Requirement)
		}
		return steps
	}
	want := []string{"direct-grant-validate-username REQUIRED", "deny players CONDITIONAL", "deny root CONDITIONAL", "direct-grant-validate-password REQUIRED"}
	if got := stepsOf("pocketbook-dev", "direct_grant"); !slices.Equal(got, want) {
		t.Errorf("the direct grant of pocketbook-dev is %v, want %v: root is denied before its password", got, want)
	}
	want = []string{"direct-grant-validate-username REQUIRED", "deny root CONDITIONAL", "direct-grant-validate-password REQUIRED"}
	if got := stepsOf("pocketbook-bff-signin", "direct_grant"); !slices.Equal(got, want) {
		t.Errorf("the direct grant of pocketbook-bff-signin is %v, want %v: root is denied before its password", got, want)
	}
	if got := stepsOf("pocketbook-bff-staff", "browser"); slices.Contains(got, "deny root CONDITIONAL") {
		t.Errorf("the browser flow of the staff is %v: it denies root, which signs in there", got)
	}

	deny := flowOf(func(f realmFlow) bool { return f.Alias == "deny root" })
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
