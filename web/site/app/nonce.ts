import { createContext, useContext } from 'react';

// The nonce of the scripts of a page, which the server puts into its CSP
// (server/site.ts). entry.server.tsx provides it to the render; in the
// browser it is no longer needed and is empty.
export const NonceContext = createContext('');

export const useNonce = () => useContext(NonceContext);
