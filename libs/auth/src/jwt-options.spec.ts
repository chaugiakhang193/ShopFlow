import { MIN_SECRET_BYTES, readJwtOptions } from './jwt-options.js';

const readFrom = (values: Record<string, string>) => (key: string) =>
  values[key];

describe('readJwtOptions', () => {
  it('returns the secret when it reaches the minimum length', () => {
    const secret = 'a'.repeat(MIN_SECRET_BYTES);
    expect(readJwtOptions(readFrom({ JWT_SECRET: secret }))).toEqual({
      secret,
    });
  });

  it('throws when the variable is missing', () => {
    expect(() => readJwtOptions(readFrom({}))).toThrow(
      'JWT_SECRET must be set to verify user tokens',
    );
  });

  it('throws when the variable is empty', () => {
    expect(() => readJwtOptions(readFrom({ JWT_SECRET: '' }))).toThrow(
      'JWT_SECRET must be set to verify user tokens',
    );
  });

  it('throws when the secret is shorter than the minimum', () => {
    const secret = 'a'.repeat(MIN_SECRET_BYTES - 1);
    expect(() => readJwtOptions(readFrom({ JWT_SECRET: secret }))).toThrow(
      `JWT_SECRET must be at least ${MIN_SECRET_BYTES} bytes long`,
    );
  });
});
