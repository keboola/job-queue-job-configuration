<?php

declare(strict_types=1);

namespace Keboola\JobQueue\JobConfiguration\JobStorageApiClient;

use RuntimeException;

/**
 * The token of the job pod's own identity, used instead of a Storage token when `KBC_ACCESS_TOKEN_PATH` is set.
 * Kubernetes rotates the file, so it is read for every request and the value is never kept.
 */
class AccessTokenFile
{
    public const PATH_ENV = 'KBC_ACCESS_TOKEN_PATH';

    public function __construct(private readonly ?string $path)
    {
    }

    public static function fromEnvironment(): self
    {
        $path = getenv(self::PATH_ENV);

        return new self($path === false ? null : $path);
    }

    public function isUsed(): bool
    {
        return $this->path !== null && $this->path !== '';
    }

    /**
     * @return non-empty-string
     */
    public function read(): string
    {
        $token = $this->isUsed() ? @file_get_contents((string) $this->path) : false;
        $token = $token === false ? '' : trim($token);
        // anything else would end up in the message of the exception which refuses the header
        if ($token === '' || preg_match('/^[\x21-\x7E]+$/D', $token) !== 1) {
            throw new RuntimeException(sprintf('The access token file "%s" holds no readable token.', $this->path));
        }

        return $token;
    }
}
