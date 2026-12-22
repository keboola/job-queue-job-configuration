<?php

declare(strict_types=1);

namespace Keboola\JobQueue\JobConfiguration\JobStorageApiClient;

use GuzzleHttp\Promise\PromiseInterface;
use GuzzleHttp\Psr7\Uri;
use Keboola\StorageApiBranch\Factory\AuthType;
use Keboola\StorageApiBranch\Factory\ClientOptions;
use Psr\Http\Message\RequestInterface;
use Psr\Http\Message\ResponseInterface;
use Psr\Log\LoggerInterface;

/**
 * Base options of the Storage clients of a container which uses the pod token: every request to Storage carries the
 * token as it is in the file at that moment, and a `401` is retried once with the file read again.
 */
class PodStorageClientOptions extends ClientOptions
{
    /**
     * @param non-empty-string|null $projectId
     */
    public function __construct(
        private readonly AccessTokenFile $tokenFile,
        string $url,
        ?string $projectId,
        string $userAgent,
        LoggerInterface $logger,
    ) {
        parent::__construct(
            url: $url,
            token: $tokenFile->read(),
            logger: $logger,
            userAgent: $userAgent,
            authType: AuthType::BEARER,
            projectId: $projectId === null ? null : (int) $projectId,
        );
    }

    /**
     * @return array<mixed>
     */
    public function getClientConstructOptions(): array
    {
        $options = parent::getClientConstructOptions();
        $storageUrl = new Uri((string) $this->getUrl());
        $tokenFile = $this->tokenFile;

        $options['middlewares'] = [
            static fn(callable $handler): callable => static function (
                RequestInterface $request,
                array $requestOptions,
            ) use (
                $handler,
                $tokenFile,
                $storageUrl,
            ): PromiseInterface {
                // the token goes to Storage only, never to a redirect target
                if (Uri::composeComponents(
                    $request->getUri()->getScheme(),
                    $request->getUri()->getAuthority(),
                    '',
                    '',
                    '',
                ) !== Uri::composeComponents($storageUrl->getScheme(), $storageUrl->getAuthority(), '', '', '')) {
                    /** @var PromiseInterface $promise */
                    $promise = $handler($request, $requestOptions);

                    return $promise;
                }

                $send = static function () use ($handler, $request, $requestOptions, $tokenFile): PromiseInterface {
                    /** @var PromiseInterface $promise */
                    $promise = $handler(
                        $request->withHeader('Authorization', 'Bearer ' . $tokenFile->read()),
                        $requestOptions,
                    );

                    return $promise;
                };

                return $send()->then(static function (ResponseInterface $response) use ($request, $send) {
                    if ($response->getStatusCode() !== 401) {
                        return $response;
                    }
                    if ($request->getBody()->isSeekable()) {
                        $request->getBody()->rewind();
                    }

                    return $send();
                });
            },
        ];

        return $options;
    }
}
