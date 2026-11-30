import test from 'node:test';
import assert from 'node:assert/strict';
import os from 'node:os';
import path from 'node:path';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';

import {
  expandWhatsAppIdentifiers,
  isAllowedGroupChat,
  matchesAllowedUser,
  normalizeWhatsAppIdentifier,
  parseAllowedGroupChats,
  parseAllowedUsers,
} from './allowlist.js';

test('normalizeWhatsAppIdentifier strips jid syntax and plus prefix', () => {
  assert.equal(normalizeWhatsAppIdentifier('+19175395595@s.whatsapp.net'), '19175395595');
  assert.equal(normalizeWhatsAppIdentifier('267383306489914@lid'), '267383306489914');
  assert.equal(normalizeWhatsAppIdentifier('19175395595:12@s.whatsapp.net'), '19175395595');
});

test('expandWhatsAppIdentifiers resolves phone and lid aliases from session files', () => {
  const sessionDir = mkdtempSync(path.join(os.tmpdir(), 'hermes-wa-allowlist-'));

  try {
    writeFileSync(path.join(sessionDir, 'lid-mapping-19175395595.json'), JSON.stringify('267383306489914'));
    writeFileSync(path.join(sessionDir, 'lid-mapping-267383306489914_reverse.json'), JSON.stringify('19175395595'));

    const aliases = expandWhatsAppIdentifiers('267383306489914@lid', sessionDir);
    assert.deepEqual([...aliases].sort(), ['19175395595', '267383306489914']);
  } finally {
    rmSync(sessionDir, { recursive: true, force: true });
  }
});

test('matchesAllowedUser accepts mapped lid sender when allowlist only contains phone number', () => {
  const sessionDir = mkdtempSync(path.join(os.tmpdir(), 'hermes-wa-allowlist-'));

  try {
    writeFileSync(path.join(sessionDir, 'lid-mapping-19175395595.json'), JSON.stringify('267383306489914'));
    writeFileSync(path.join(sessionDir, 'lid-mapping-267383306489914_reverse.json'), JSON.stringify('19175395595'));

    const allowedUsers = parseAllowedUsers('+19175395595');
    assert.equal(matchesAllowedUser('267383306489914@lid', allowedUsers, sessionDir), true);
    assert.equal(matchesAllowedUser('188012763865257@lid', allowedUsers, sessionDir), false);
  } finally {
    rmSync(sessionDir, { recursive: true, force: true });
  }
});

test('matchesAllowedUser treats * as allow-all wildcard', () => {
  const sessionDir = mkdtempSync(path.join(os.tmpdir(), 'hermes-wa-allowlist-'));

  try {
    const allowedUsers = parseAllowedUsers('*');
    assert.equal(matchesAllowedUser('19175395595@s.whatsapp.net', allowedUsers, sessionDir), true);
    assert.equal(matchesAllowedUser('267383306489914@lid', allowedUsers, sessionDir), true);
  } finally {
    rmSync(sessionDir, { recursive: true, force: true });
  }
});

test('matchesAllowedUser rejects everyone when allowlist is empty (#8389)', () => {
  // Regression guard: empty allowlist used to return true (allow-everyone),
  // which let any stranger DM the bridge and trigger a Python-side
  // pairing-code reply. Secure default is now "reject unless explicitly
  // configured"; operators who want an open bot must set `*`.
  const sessionDir = mkdtempSync(path.join(os.tmpdir(), 'hermes-wa-allowlist-'));

  try {
    const empty = parseAllowedUsers('');
    assert.equal(empty.size, 0);
    assert.equal(matchesAllowedUser('19175395595@s.whatsapp.net', empty, sessionDir), false);
    assert.equal(matchesAllowedUser('267383306489914@lid', empty, sessionDir), false);

    // Null/undefined allowlist (defensive) also rejects.
    assert.equal(matchesAllowedUser('19175395595@s.whatsapp.net', null, sessionDir), false);
    assert.equal(matchesAllowedUser('19175395595@s.whatsapp.net', undefined, sessionDir), false);
  } finally {
    rmSync(sessionDir, { recursive: true, force: true });
  }
});

test('group chat allowlist admits listed groups only, by exact JID', () => {
  const groups = parseAllowedGroupChats(' 120363433458879409@g.us , 120363000000000001@g.us ,, ');

  assert.equal(groups.size, 2);
  assert.equal(isAllowedGroupChat('120363433458879409@g.us', groups), true);
  assert.equal(isAllowedGroupChat('120363000000000001@g.us', groups), true);
  assert.equal(isAllowedGroupChat('120363999999999999@g.us', groups), false);
  assert.equal(isAllowedGroupChat('120363433458879409@G.US', groups), false);
});

test('group chat allowlist never admits DMs, wildcards or an empty list', () => {
  // A DM JID or "*" in the variable is dropped: this list can only open groups.
  const groups = parseAllowedGroupChats('*, 5511999990000@s.whatsapp.net, 267383306489914@lid, status@broadcast');
  assert.equal(groups.size, 0);
  assert.equal(isAllowedGroupChat('5511999990000@s.whatsapp.net', groups), false);
  assert.equal(isAllowedGroupChat('120363433458879409@g.us', groups), false);

  const listed = parseAllowedGroupChats('120363433458879409@g.us');
  assert.equal(isAllowedGroupChat('5511999990000@s.whatsapp.net', listed), false);
  assert.equal(isAllowedGroupChat('', listed), false);
  assert.equal(isAllowedGroupChat(undefined, listed), false);

  for (const empty of [parseAllowedGroupChats(''), parseAllowedGroupChats(undefined), null, undefined]) {
    assert.equal(isAllowedGroupChat('120363433458879409@g.us', empty), false);
  }
});
