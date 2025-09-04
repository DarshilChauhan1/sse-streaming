import { Controller, Get, Query, Sse, BadRequestException, InternalServerErrorException, Logger } from '@nestjs/common';
import { AppService } from './app.service';
import { Observable } from 'rxjs';
import { map, catchError } from 'rxjs/operators';

interface SseEvent {
  data: string;
  id?: string;
  type?: string;
  retry?: number;
}

@Controller()
export class AppController {
  private readonly logger = new Logger(AppController.name);

  constructor(private readonly appService: AppService) {}

  @Sse('chat/stream')
  streamChat(@Query('prompt') prompt: string): Observable<SseEvent> {
    if (!prompt) {
      throw new BadRequestException('Prompt query parameter is required');
    }
    return this.appService.chatStream(prompt).pipe(
      map(chunk => ({ data: JSON.stringify(chunk) })), // Ensure data is a string
      catchError(err => {
        this.logger.error('Error in chat stream', err);
        const errorResponse = {
          error: err.message || 'Internal server error',
          code: err.code || 'INTERNAL_ERROR',
          statusCode: err.statusCode || 500,
          timestamp: Date.now()
        };
        return new Observable<SseEvent>(observer => {
          observer.next({ data: JSON.stringify(errorResponse), type: 'error' });
          observer.complete();
        });
      })
    )
  }
}
