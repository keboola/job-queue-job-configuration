<?php

declare(strict_types=1);

namespace Keboola\JobQueue\JobConfiguration\Tracing;

use JsonException;
use RuntimeException;

/**
 * Carries the W3C trace context from the service container to a step container through the step data dir.
 *
 * The service container writes it before it unblocks the step. The step process is not started before that
 * (command-wrapper waits for the previous step status).
 */
final readonly class StepTraceContext
{
    public const FILE_NAME = 'trace-context.json';

    public function __construct(
        private string $dataDirPath,
    ) {
    }

    /**
     * @param array<string, string> $headers
     */
    public function write(array $headers): void
    {
        if ($headers === []) {
            return;
        }

        $filePath = $this->getFilePath();
        if (file_put_contents($filePath, json_encode($headers, JSON_THROW_ON_ERROR)) === false) {
            throw new RuntimeException(sprintf('Failed to write trace context file "%s"', $filePath));
        }
    }

    /**
     * A missing or malformed file is ignored, tracing must never fail the step.
     *
     * @return array<string, string>
     */
    public function read(): array
    {
        $filePath = $this->getFilePath();
        if (!is_file($filePath)) {
            return [];
        }

        $content = @file_get_contents($filePath);
        if ($content === false) {
            return [];
        }

        try {
            $data = json_decode($content, true, flags: JSON_THROW_ON_ERROR);
        } catch (JsonException) {
            return [];
        }

        if (!is_array($data)) {
            return [];
        }

        return array_filter(
            $data,
            fn(mixed $value, mixed $key) => is_string($key) && is_string($value),
            ARRAY_FILTER_USE_BOTH,
        );
    }

    private function getFilePath(): string
    {
        return rtrim($this->dataDirPath, '/') . '/' . self::FILE_NAME;
    }
}
