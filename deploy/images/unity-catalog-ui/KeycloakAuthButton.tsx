// Sign-in of the Unity Catalog UI through Keycloak: authorization code flow with PKCE (public client, no secret).
// The id token that comes back is given to the UI, which exchanges it at the UC server for a session cookie
// (POST /auth/tokens), the same path as the Google sign-in. UC then finds the user by the `email` of the token.
import { Button } from 'antd';
import { useEffect, useRef, useState } from 'react';

const realm = `${process.env.REACT_APP_KEYCLOAK_URL}/realms/${process.env.REACT_APP_KEYCLOAK_REALM_ID}/protocol/openid-connect`;
const clientId = process.env.REACT_APP_KEYCLOAK_CLIENT_ID as string;
const VERIFIER = 'kc_pkce_verifier';
const STATE = 'kc_state';

const redirectUri = () => `${window.location.origin}/`;
const base64Url = (bytes: Uint8Array) =>
  btoa(String.fromCharCode(...Array.from(bytes)))
    .replace(/\+/g, '-')
    .replace(/\//g, '_')
    .replace(/=+$/, '');
const random = () => base64Url(crypto.getRandomValues(new Uint8Array(32)));

async function startSignIn() {
  const verifier = random();
  const state = random();
  sessionStorage.setItem(VERIFIER, verifier);
  sessionStorage.setItem(STATE, state);
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(verifier));
  const query = new URLSearchParams({
    client_id: clientId,
    response_type: 'code',
    scope: 'openid email profile',
    redirect_uri: redirectUri(),
    state,
    code_challenge: base64Url(new Uint8Array(digest)),
    code_challenge_method: 'S256',
    // No `prompt: 'login'`: the browser has one Keycloak session for every app of the realm. A forced login form offers
    // "Restart login", which ends that session and leaves Airflow with a dead token (403 on every page). To change user,
    // sign out (signOutOfKeycloak below) or use another browser window.
  });
  window.location.assign(`${realm}/auth?${query}`);
}

// Ends the Keycloak session of this browser (RP-initiated logout), so that the next sign-in asks for a user again.
// It signs the browser out of the other apps of realm `aml` too: that is what signing out of single sign-on means.
// Keycloak asks to confirm, because no id token is kept to pass as id_token_hint.
export function signOutOfKeycloak() {
  const query = new URLSearchParams({ client_id: clientId, post_logout_redirect_uri: redirectUri() });
  window.location.assign(`${realm}/logout?${query}`);
}

async function idTokenFor(code: string, verifier: string): Promise<string> {
  const response = await fetch(`${realm}/token`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body: new URLSearchParams({
      grant_type: 'authorization_code',
      client_id: clientId,
      code,
      redirect_uri: redirectUri(),
      code_verifier: verifier,
    }),
  });
  if (!response.ok) throw new Error(`Keycloak answered ${response.status}`);
  return (await response.json()).id_token;
}

export default function KeycloakAuthButton({ onSignIn }: { onSignIn: (idToken: string) => Promise<void> }) {
  const [error, setError] = useState('');
  const handled = useRef(false);

  useEffect(() => {
    const query = new URLSearchParams(window.location.search);
    const code = query.get('code');
    const verifier = sessionStorage.getItem(VERIFIER);
    // only an answer to a sign-in that this tab started is accepted (state)
    if (handled.current || !code || !verifier || query.get('state') !== sessionStorage.getItem(STATE)) return;
    handled.current = true;
    sessionStorage.removeItem(VERIFIER);
    sessionStorage.removeItem(STATE);
    window.history.replaceState({}, '', '/');
    idTokenFor(code, verifier)
      .then(onSignIn)
      .catch((reason: Error) => setError(reason.message));
  }, [onSignIn]);

  return (
    <>
      <Button type="primary" style={{ width: 240, height: 40 }} onClick={() => void startSignIn()}>
        Continue with Keycloak
      </Button>
      {error && <span style={{ color: '#cf1322' }}>Sign-in failed: {error}</span>}
    </>
  );
}
