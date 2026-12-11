"""Google Wallet rewards card: signed Save URL and atomic single-use issuance."""
from concurrent.futures import ThreadPoolExecutor
import json

import jwt
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from sqlalchemy import event, text
from sqlalchemy.exc import IntegrityError
from sqlmodel import Session, select

from app.loyalty import google_pass, member_codes
from app.loyalty.google_pass import GooglePassError, configured, save_link
from app.loyalty.models import LoyaltyWalletCard
from app.loyalty.wallet import platforms
from test_loyalty_service import store
from test_loyalty_wallet import SHOP, client, enabled, path

SERIAL = 'b' * 32
CODE = 'DGR1' + 'B' * 26


@pytest.fixture(scope='module')
def credentials(tmp_path_factory):
    folder = tmp_path_factory.mktemp('google')
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode()
    valid = folder / 'wallet.json'
    valid.write_text(json.dumps({
        'type': 'service_account',
        'client_email': 'wallet@degen.example.test',
        'private_key': pem,
    }), encoding='utf-8')
    bad_type = folder / 'wrong-type.json'
    bad_type.write_text(json.dumps({'type': 'authorized_user', 'client_email': 'x', 'private_key': pem}), encoding='utf-8')
    bad_key = folder / 'bad-key.json'
    bad_key.write_text(json.dumps({'type': 'service_account', 'client_email': 'wallet@degen.example.test', 'private_key': 'not-a-key'}), encoding='utf-8')
    pub_pem = key.public_key().public_bytes(
        serialization.Encoding.PEM,
        serialization.PublicFormat.SubjectPublicKeyInfo,
    ).decode()
    public_as_private = folder / 'public-key.json'
    public_as_private.write_text(json.dumps({
        'type': 'service_account',
        'client_email': 'wallet@degen.example.test',
        'private_key': pub_pem,
    }), encoding='utf-8')
    junk = folder / 'junk.json'
    junk.write_text('{broken', encoding='utf-8')
    return {
        'public_key': key.public_key(),
        'valid': str(valid),
        'bad_type': str(bad_type),
        'bad_key': str(bad_key),
        'public_as_private': str(public_as_private),
        'junk': str(junk),
    }


def google_settings(credentials, **changes):
    return enabled(**{
        'loyalty_google_class_id': '1234.rewards',
        'loyalty_google_credentials_path': credentials['valid'],
        **changes,
    })


def test_unavailable_until_valid_class_id_and_credentials_file_exist(credentials):
    assert not configured(enabled()) and platforms(enabled()) == []
    assert not configured(google_settings(credentials, loyalty_google_class_id='bad-class'))
    assert not configured(google_settings(credentials, loyalty_google_credentials_path=credentials['valid'] + '.missing'))
    assert configured(google_settings(credentials)) and platforms(google_settings(credentials)) == ['google']
    with pytest.raises(GooglePassError):
        save_link(enabled(), SERIAL, CODE)


@pytest.mark.parametrize('serial,code', [('short', CODE), (SERIAL, 'bad code'), (None, CODE)])
def test_bad_card_details_are_refused(credentials, serial, code):
    with pytest.raises(GooglePassError):
        save_link(google_settings(credentials), serial, code)


@pytest.mark.parametrize('key_name', ['bad_type', 'bad_key', 'public_as_private', 'junk'])
def test_invalid_credentials_are_refused(credentials, key_name):
    with pytest.raises(GooglePassError):
        save_link(google_settings(credentials, loyalty_google_credentials_path=credentials[key_name]), SERIAL, CODE)


def test_google_membership_card_signed_single_use_and_scannable(store, credentials):
    settings = google_settings(credentials)
    c = client(store, settings)
    link = path(c)
    landing = c.get(link)
    assert 'Add to Google Wallet' in landing.text and 'Apple' not in landing.text
    assert 'https://pay.google.com' in landing.headers['content-security-policy']
    result = c.post(link + '/google', follow_redirects=False)
    assert result.status_code == 303 and result.headers['cache-control'] == 'no-store'
    url = result.headers['location']
    prefix = 'https://pay.google.com/gp/v/save/'
    assert url.startswith(prefix)
    claims = jwt.decode(url[len(prefix):], credentials['public_key'], algorithms=['RS256'], audience='google')
    assert claims['origins'] == ['cards.example.test']
    obj, = claims['payload']['loyaltyObjects']
    assert obj['classId'] == '1234.rewards' and 'loyaltyPoints' not in obj
    assert 'gid://' not in json.dumps(obj) and '101' not in obj['id']
    assert member_codes.resolve(store.engine, settings, SHOP, obj['barcode']['value']) == '101'
    assert c.post(link + '/google', follow_redirects=False).status_code == 404
    assert c.get(link).status_code == 404
    with Session(store.engine) as db:
        record = db.exec(select(LoyaltyWalletCard)).one()
        assert record.platform == 'google' and obj['id'] == '1234.' + record.serial


@pytest.mark.parametrize('failure', ['credentials', 'signing', 'card_record'])
def test_failed_google_issuance_can_retry_same_link_without_partial_records(store, credentials, monkeypatch, failure):
    settings = google_settings(credentials)
    c = client(store, settings)
    link = path(c)
    with monkeypatch.context() as patch:
        if failure == 'credentials':
            c_broken = client(store, google_settings(credentials, loyalty_google_credentials_path=credentials['bad_key']))
            failed = c_broken.post(link + '/google', follow_redirects=False)
        elif failure == 'signing':
            def fail_link(*args):
                raise GooglePassError('google_wallet_signing_failed')
            patch.setattr(google_pass, 'save_link', fail_link)
            failed = c.post(link + '/google', follow_redirects=False)
        else:
            def fail_insert(*args):
                raise IntegrityError('synthetic insert failure', {}, None)
            event.listen(LoyaltyWalletCard, 'before_insert', fail_insert)
            try:
                failed = c.post(link + '/google', follow_redirects=False)
            finally:
                event.remove(LoyaltyWalletCard, 'before_insert', fail_insert)
    assert failed.status_code == 503
    assert '<form method="post"><button type="submit">Try again</button>' in failed.text
    with store.engine.connect() as connection:
        for table in ('loyalty_wallet_card', 'loyalty_member_code'):
            assert connection.execute(text(f'SELECT COUNT(*) FROM {table}')).scalar_one() == 0
    assert c.get(link).status_code == 200
    assert c.post(link + '/google', follow_redirects=False).status_code == 303
    assert c.post(link + '/google', follow_redirects=False).status_code == 404


def test_two_phones_racing_google_pass_get_one_card(store, credentials):
    c = client(store, google_settings(credentials))
    link = path(c)
    with ThreadPoolExecutor(2) as pool:
        replies = list(pool.map(lambda _: c.post(link + '/google', follow_redirects=False), range(2)))
    assert sorted(reply.status_code for reply in replies) == [303, 404]
    with store.engine.connect() as connection:
        assert connection.execute(text('SELECT COUNT(*) FROM loyalty_wallet_card')).scalar_one() == 1


def test_google_route_is_closed_when_unset_off_unknown_or_oversized(store, credentials):
    c = client(store, google_settings(credentials))
    link = path(c)
    assert client(store, enabled()).post(link + '/google', follow_redirects=False).status_code == 404
    assert client(store, google_settings(credentials, loyalty_wallet_enrollment_enabled=False)).post(
        link + '/google', follow_redirects=False).status_code == 404
    assert c.post('/rewards/card/' + 'B' * 43 + '/google', follow_redirects=False).status_code == 404
    assert c.post(link + '/google', content=b'x' * 2000, follow_redirects=False).status_code == 404
    assert c.get(link + '/google').status_code in (404, 405)
    assert c.post(link + '/google', follow_redirects=False).status_code == 303
