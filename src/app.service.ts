import { Injectable, Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import OpenAI from 'openai';
import { Observable, throwError, EMPTY } from 'rxjs';
import { catchError, timeout, finalize } from 'rxjs/operators';

interface StreamResponse {
  id: string;
  createdAt: number;
  data: string;
  finished?: boolean;
  finishReason?: string;
}

interface StreamError {
  error: string;
  code?: string;
  statusCode?: number;
  timestamp: number;
}

@Injectable()
export class AppService {
  private readonly openAI: OpenAI;
  private readonly streamTimeout = 30000; // 30 seconds timeout

  constructor(private readonly configService: ConfigService) {
    const apiKey = this.configService.get<string>('OPENAI_API_KEY');
    console.log('API Key Loaded:', apiKey);
    this.openAI = new OpenAI({
      apiKey
    });
  }

  chatStream(prompt: string): Observable<StreamResponse> {
    return new Observable<StreamResponse>(observer => {
      let abortController: AbortController;

      const startStream = async () => {
        try {
          abortController = new AbortController();

          const responseStream = await this.openAI.chat.completions.create({
            model: 'gpt-4.1',
            messages: [
              { role: 'user', content: prompt }
            ],
            max_completion_tokens: 500,
            stream: true
          }, { signal: abortController.signal });
  
          let totalChunks = 0;
          for await (const chunk of responseStream) {
            if (observer.closed) break;
  
            totalChunks++;
            const delta = chunk.choices[0]?.delta;
            const content = delta?.content || '';
            console.log('Received chunk:', content);
            const finishReason = chunk.choices[0]?.finish_reason;
  
            observer.next({
              id: chunk.id,
              createdAt: chunk.created,
              data: content,
              finished: !!finishReason,
              finishReason: finishReason || undefined,
            });
  
            if (finishReason) {
              observer.complete();
              return;
            }
          }
        } catch (error) {
          //if there is any error abott the stream
          const streamError: StreamError = {
            error: error instanceof Error ? error.message : 'Unknown error',
            code: (error as any)?.code,
            statusCode: (error as any)?.status,
            timestamp: Date.now(),
          };
          observer.error(streamError);
        }
      }

      startStream();

      // this is for when the clinet disconnects or unsubscribes
      return () => {
        if (abortController) {
          abortController.abort();
        }
      };
    }).pipe(
      // you can set a timeout for the entire stream
      timeout(this.streamTimeout),
    );
  }

}
