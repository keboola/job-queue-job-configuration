<?php

declare(strict_types=1);

namespace Keboola\JobQueue\JobConfiguration\Tests\Tracing;

use Keboola\JobQueue\JobConfiguration\Tracing\StepTraceContext;
use Keboola\Temp\Temp;
use PHPUnit\Framework\TestCase;

class StepTraceContextTest extends TestCase
{
    private const TRACEPARENT = '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01';

    private string $dataDirPath;

    protected function setUp(): void
    {
        parent::setUp();
        $this->dataDirPath = (new Temp())->getTmpFolder();
    }

    public function testWrittenContextIsReadBack(): void
    {
        $carrier = ['traceparent' => self::TRACEPARENT, 'tracestate' => 'vendor=value'];

        (new StepTraceContext($this->dataDirPath))->write($carrier);

        self::assertSame($carrier, (new StepTraceContext($this->dataDirPath))->read());
    }

    public function testFileHoldsW3cHeaders(): void
    {
        (new StepTraceContext($this->dataDirPath))->write(['traceparent' => self::TRACEPARENT]);

        self::assertSame(
            ['traceparent' => self::TRACEPARENT],
            json_decode(
                (string) file_get_contents($this->dataDirPath . '/' . StepTraceContext::FILE_NAME),
                true,
                flags: JSON_THROW_ON_ERROR,
            ),
        );
    }

    public function testEmptyContextWritesNoFile(): void
    {
        (new StepTraceContext($this->dataDirPath))->write([]);

        self::assertFileDoesNotExist($this->dataDirPath . '/' . StepTraceContext::FILE_NAME);
    }

    public function testReadWithoutFileReturnsNoContext(): void
    {
        self::assertSame([], (new StepTraceContext($this->dataDirPath))->read());
    }

    public function testReadIgnoresMalformedFile(): void
    {
        file_put_contents($this->dataDirPath . '/' . StepTraceContext::FILE_NAME, '{"traceparent": ');

        self::assertSame([], (new StepTraceContext($this->dataDirPath))->read());
    }

    public function testReadSkipsNonStringValues(): void
    {
        file_put_contents(
            $this->dataDirPath . '/' . StepTraceContext::FILE_NAME,
            (string) json_encode(['traceparent' => self::TRACEPARENT, 'tracestate' => 123]),
        );

        self::assertSame(
            ['traceparent' => self::TRACEPARENT],
            (new StepTraceContext($this->dataDirPath))->read(),
        );
    }
}
