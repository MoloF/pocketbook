package standtest

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// The settings of the brands of the stand, which `make up` applies
// (DEC-100175), from the directory of this package.
const brandsFile = "../../deploy/compose/wallet/brands.sql"

// seededBrand is a row of wallet.brands in the seed: its id, its domain and
// its currencies.
var seededBrand = regexp.MustCompile(`\('([0-9a-f-]{36})', '[^']*', '([^']+)'`)

// seededCurrency is a row of wallet.brand_currencies in the seed: its brand
// and whether it is the default.
var seededCurrency = regexp.MustCompile(`\('([0-9a-f-]{36})'::uuid, '[A-Z]+', [^)]*, (true|false)\)`)

// checkSeededBrands returns what the seed of the brands breaks against the
// realm: every organization of the realm has settings by its id, with the
// domain <alias>.localhost the web-proxy serves it on (MEC-WEB), no brand
// the realm does not have, and every brand of the seed one default
// currency. nil when nothing.
func checkSeededBrands(seed, realm string) error {
	var parsed struct {
		Organizations []struct {
			ID    string `json:"id"`
			Alias string `json:"alias"`
		} `json:"organizations"`
	}
	if err := json.Unmarshal([]byte(realm), &parsed); err != nil {
		return fmt.Errorf("the realm is not JSON: %w", err)
	}
	domains := map[string]string{}
	for _, match := range seededBrand.FindAllStringSubmatch(seed, -1) {
		domains[match[1]] = match[2]
	}
	defaults := map[string]int{}
	for _, match := range seededCurrency.FindAllStringSubmatch(seed, -1) {
		if match[2] == "true" {
			defaults[match[1]]++
		} else if _, seen := defaults[match[1]]; !seen {
			defaults[match[1]] = 0
		}
	}
	var problems []string
	var known []string
	for _, org := range parsed.Organizations {
		known = append(known, org.ID)
		switch domain, found := domains[org.ID]; {
		case !found:
			problems = append(problems, fmt.Sprintf("the organization %s (%s) has no settings in the seed", org.Alias, org.ID))
		case domain != org.Alias+".localhost":
			problems = append(problems, fmt.Sprintf("the brand %s has the domain %q, want %s.localhost", org.Alias, domain, org.Alias))
		}
	}
	for id := range domains {
		if !slices.Contains(known, id) {
			problems = append(problems, fmt.Sprintf("the seed has the brand %s, which no organization of the realm is", id))
		}
		if defaults[id] != 1 {
			problems = append(problems, fmt.Sprintf("the brand %s has %d default currencies in the seed, want 1", id, defaults[id]))
		}
	}
	if len(problems) == 0 {
		return nil
	}
	slices.Sort(problems)
	return fmt.Errorf("%s", strings.Join(problems, "; "))
}

// The seed gives Brand A and Brand B of the realm their settings, by the ids
// of their organizations, on the hosts of the web-proxy (PR-100361). A seed
// that names another brand, misses one or gives one a second default is
// refused.
func TestTheSeedOfTheBrandsIsTheRealm(t *testing.T) {
	seed, err := os.ReadFile(brandsFile)
	if err != nil {
		t.Fatal(err)
	}
	realm, err := os.ReadFile(realmFile)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkSeededBrands(string(seed), string(realm)); err != nil {
		t.Fatalf("the seed of the brands: %v", err)
	}
	if found := len(seededBrand.FindAllString(string(seed), -1)); found != 2 {
		t.Fatalf("the seed names %d brands, want the 2 of the realm: the check reads nothing", found)
	}

	const brandA = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	for _, tt := range []struct {
		name, from, to, want string
	}{
		{name: "an id the realm does not have", from: "('" + brandA + "', 'Brand A'", to: "('cccccccc-cccc-4ccc-8ccc-cccccccccccc', 'Brand A'", want: "no settings in the seed"},
		{name: "another host", from: "'brand-a.localhost'", to: "'brand-a.example'", want: `has the domain "brand-a.example"`},
		{name: "two defaults", from: "'" + brandA + "'::uuid, 'USD', 2::smallint, 1::numeric, 1000::numeric, true, false", to: "'" + brandA + "'::uuid, 'USD', 2::smallint, 1::numeric, 1000::numeric, true, true", want: "2 default currencies"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			broken := strings.Replace(string(seed), tt.from, tt.to, 1)
			if broken == string(seed) {
				t.Fatalf("the seed has no %q to break", tt.from)
			}
			err := checkSeededBrands(broken, string(realm))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("the check said %v, want %q", err, tt.want)
			}
		})
	}
}
